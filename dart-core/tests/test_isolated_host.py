"""Independent tests for the isolated SQLite DSHHostProtocol adapter.

All data and paths are temporary and synthetic.  No real DSH desktop,
window, profile, quota, network or external host is opened or changed.
"""

from __future__ import annotations

import hashlib
import multiprocessing
import tempfile
import threading
import unittest
from pathlib import Path

import test_d_handoff as d
from dart_core import c_control as C
from dart_core import d_handoff as D
from dart_core.d_dsh import DSHHandoffAdapter
from dart_core.isolated_host import IsolatedDSHHost, IsolatedHostError


def _replay_process(
    path: str,
    workspace: str,
    target: str,
    project: str,
    handoff_id: str,
    digest: str,
    text: str,
    barrier,
    queue,
) -> None:
    """Spawnable worker: construct its own handle, then replay the same request."""

    try:
        host = IsolatedDSHHost(
            path,
            workspace=workspace,
            target_session_id=target,
            project_id=project,
            clock=lambda: 12_345.0,
        )
        barrier.wait(timeout=30)
        queued = host.enqueue(handoff_id, digest, target)
        conversation = host.create_conversation(
            handoff_id, digest, text, project, workspace
        )
        inbox = host.new_thread_received(
            handoff_id, conversation["thread_id"], digest
        )
        queue.put(
            {
                "enqueue": queued["receipt_id"],
                "create": conversation["receipt_id"],
                "thread": conversation["thread_id"],
                "inbox": inbox["receipt_id"],
            }
        )
    except BaseException as exc:  # pragma: no cover - reported to the parent
        try:
            queue.put({"error": f"{type(exc).__name__}: {exc}"})
        except Exception:
            pass


class IsolatedHostProtocolTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name).resolve()
        self.workspace_dir = self.root / "workspace"
        self.workspace_dir.mkdir()
        self.workspace = str(self.workspace_dir)
        self.db_path = self.root / "isolated-host.sqlite3"
        self.clock = d.FakeClock(10_000.0)
        self.host = self._host()

    def _host(self, path: Path | None = None, **overrides) -> IsolatedDSHHost:
        kwargs = {
            "workspace": self.workspace,
            "target_session_id": "session-1",
            "project_id": "project-1",
            "clock": self.clock,
        }
        kwargs.update(overrides)
        return IsolatedDSHHost(path if path is not None else self.db_path, **kwargs)

    def _assert_reason(self, reason: str, function, *args, **kwargs) -> IsolatedHostError:
        with self.assertRaises(IsolatedHostError) as caught:
            function(*args, **kwargs)
        self.assertEqual(caught.exception.reason, reason)
        return caught.exception

    def _flow(self, host: IsolatedDSHHost, handoff_id: str = "h-1", **kwargs) -> tuple[dict, dict, dict]:
        digest = kwargs.pop("digest", "digest-1")
        text = kwargs.pop("text", '{"body":"synthetic handoff"}')
        project = kwargs.pop("project", "project-1")
        queued = host.enqueue(handoff_id, digest, "session-1")
        conversation = host.create_conversation(
            handoff_id, digest, text, project, self.workspace
        )
        inbox = host.new_thread_received(
            handoff_id, conversation["thread_id"], digest
        )
        return queued, conversation, inbox

    def test_off_blocks_writes_but_preserves_receipts(self):
        host = self.host
        host.enqueue("old","d","session-1")
        self._host().set_armed(False)
        self._assert_reason("host_not_armed",host.enqueue,"new","d","session-1")
        self._assert_reason("host_not_armed",host.create_conversation,
                            "old","d","body","project-1",self.workspace)
        self.assertEqual(host.query_enqueue("old")["outcome"],"found")
        self.assertEqual(host.list_conversations(),[])

    def test_replay_conflicts_and_prerequisites(self) -> None:
        host = self.host
        self.assertEqual(
            host.query_enqueue("missing"), {"outcome": "not_found", "receipt": None}
        )
        self._assert_reason(
            "queue_missing",
            host.create_conversation,
            "missing",
            "digest",
            "body",
            "project-1",
            self.workspace,
        )
        self.assertEqual(host.events("missing"), [])

        queued = host.enqueue("h-1", "digest-1", "session-1")
        self.assertEqual(queued, host.enqueue("h-1", "digest-1", "session-1"))
        self.assertEqual(
            host.query_enqueue("h-1"), {"outcome": "found", "receipt": queued}
        )
        self._assert_reason(
            "receipt_conflict", host.enqueue, "h-1", "digest-2", "session-1"
        )
        self._assert_reason(
            "target_mismatch", host.enqueue, "h-target", "digest-1", "session-2"
        )
        self.assertEqual(
            host.query_enqueue("h-target"), {"outcome": "not_found", "receipt": None}
        )

        conversation = host.create_conversation(
            "h-1", "digest-1", '{"body":"synthetic handoff"}', "project-1", self.workspace
        )
        self.assertEqual(
            conversation,
            host.create_conversation(
                "h-1", "digest-1", '{"body":"synthetic handoff"}', "project-1", self.workspace
            ),
        )
        self.assertEqual(
            host.query_conversation("h-1"),
            {"outcome": "found", "receipt": conversation},
        )
        self._assert_reason(
            "receipt_conflict",
            host.create_conversation,
            "h-1",
            "digest-1",
            "different body",
            "project-1",
            self.workspace,
        )

        host.enqueue("h-2", "digest-2", "session-1")
        self._assert_reason(
            "conversation_missing",
            host.new_thread_received,
            "h-2",
            "no-such-thread",
            "digest-2",
        )

        inbox = host.new_thread_received("h-1", conversation["thread_id"], "digest-1")
        self.assertEqual(
            inbox, host.new_thread_received("h-1", conversation["thread_id"], "digest-1")
        )
        self.assertEqual(
            host.query_new_thread("h-1"), {"outcome": "found", "receipt": inbox}
        )
        self._assert_reason(
            "thread_mismatch",
            host.new_thread_received,
            "h-1",
            "other-thread",
            "digest-1",
        )
        self._assert_reason(
            "digest_mismatch",
            host.new_thread_received,
            "h-1",
            conversation["thread_id"],
            "digest-other",
        )
        self.assertEqual(
            [event["kind"] for event in host.events("h-1")],
            ["enqueue", "conversation_created", "inbox_received"],
        )

    def test_wrong_target_cwd_and_project_are_rejected_before_mutation(self) -> None:
        host = self.host
        self._assert_reason(
            "target_mismatch", host.enqueue, "h-bad", "digest", "session-2"
        )
        self.assertEqual(
            host.query_enqueue("h-bad"), {"outcome": "not_found", "receipt": None}
        )
        self.assertEqual(host.events("h-bad"), [])

        host.enqueue("h-cwd", "digest", "session-1")
        other_workspace = str(self.root / "other-workspace")
        self._assert_reason(
            "cwd_mismatch",
            host.create_conversation,
            "h-cwd",
            "digest",
            "body",
            "project-1",
            other_workspace,
        )
        self.assertEqual(host.query_conversation("h-cwd")["outcome"], "not_found")
        self.assertEqual([event["kind"] for event in host.events("h-cwd")], ["enqueue"])

        host.enqueue("h-project", "digest", "session-1")
        self._assert_reason(
            "project_mismatch",
            host.create_conversation,
            "h-project",
            "digest",
            "body",
            "other-project",
            self.workspace,
        )
        self.assertEqual(host.query_conversation("h-project")["outcome"], "not_found")

        # A host without a preconfigured project binds it on the first isolated
        # conversation and refuses a later conversation from another project.
        unbound = IsolatedDSHHost(
            self.root / "unbound-project.sqlite3",
            self.clock,
            workspace=self.workspace,
            target_session_id="session-1",
        )
        unbound.enqueue("p-1", "digest-1", "session-1")
        first = unbound.create_conversation(
            "p-1", "digest-1", "body-one", "project-x", self.workspace
        )
        self.assertTrue(first["created"])
        self.assertEqual(unbound.project_id, "project-x")
        unbound.enqueue("p-2", "digest-2", "session-1")
        self._assert_reason(
            "project_mismatch",
            unbound.create_conversation,
            "p-2",
            "digest-2",
            "body-two",
            "project-y",
            self.workspace,
        )
        self.assertEqual(unbound.query_conversation("p-2")["outcome"], "not_found")

    def test_restart_preserves_readback_receipts_bodies_and_binding(self) -> None:
        text = '{"body":"合成正文\\n第二行 ✨","quoted":"a \\"value\\""}'
        queued, conversation, inbox = self._flow(
            self.host, "h-restart", text=text
        )
        self.host.set_armed(False)
        self.host.set_auto_generation(7)
        before = self.host.readback("h-restart")
        self.assertFalse(before["armed"])
        self.assertEqual(before["target_session_id"], "session-1")
        self.assertEqual(before["workspace"], self.workspace)
        self.assertEqual(before["auto_generation"], 7)
        self.assertEqual(before["read_at"], self.clock.value)

        reopened = self._host()
        self.assertEqual(reopened.readback("h-restart"), before)
        self.assertFalse(reopened.armed)
        self.assertEqual(reopened.auto_generation, 7)
        self.assertEqual(
            reopened.query_enqueue("h-restart"),
            {"outcome": "found", "receipt": queued},
        )
        self.assertEqual(
            reopened.query_conversation("h-restart"),
            {"outcome": "found", "receipt": conversation},
        )
        self.assertEqual(
            reopened.query_new_thread("h-restart"),
            {"outcome": "found", "receipt": inbox},
        )
        stored_conversation = reopened.read_conversation("h-restart")
        self.assertEqual(stored_conversation["package_text"], text)
        stored_inbox = reopened.read_inbox("h-restart")
        self.assertEqual(stored_inbox["package_text"], text)
        self.assertEqual(
            stored_inbox["package_text_sha256"],
            hashlib.sha256(text.encode("utf-8")).hexdigest(),
        )
        self.assertEqual(len(reopened.list_conversations()), 1)
        self.assertEqual(len(reopened.list_inbox()), 1)
        self.assertEqual(
            [event["kind"] for event in reopened.events("h-restart")],
            ["enqueue", "conversation_created", "inbox_received"],
        )

        self._assert_reason(
            "target_mismatch", self._host, target_session_id="session-2"
        )
        self._assert_reason(
            "workspace_mismatch",
            self._host,
            workspace=str(self.root / "another-workspace"),
        )
        self._assert_reason("project_mismatch", self._host, project_id="project-2")

        armed_again = self._host(armed=True)
        self.assertTrue(armed_again.readback("h-restart")["armed"])
        self.assertTrue(self._host().armed)

    def test_lost_receipts_are_recoverable_by_authoritative_query(self) -> None:
        host = self.host
        handoff_id = "h-lost"
        text = "lost-response synthetic body"

        host.fail_enqueue_after_commit = True
        self._assert_reason(
            "receipt_lost", host.enqueue, handoff_id, "digest-1", "session-1"
        )
        queued_answer = host.query_enqueue(handoff_id)
        self.assertEqual(queued_answer["outcome"], "found")
        queued = queued_answer["receipt"]
        self.assertTrue(queued["accepted"])
        self.assertEqual(
            host.enqueue(handoff_id, "digest-1", "session-1"), queued
        )

        host.fail_create_after_commit = True
        self._assert_reason(
            "receipt_lost",
            host.create_conversation,
            handoff_id,
            "digest-1",
            text,
            "project-1",
            self.workspace,
        )
        conversation_answer = host.query_conversation(handoff_id)
        self.assertEqual(conversation_answer["outcome"], "found")
        conversation = conversation_answer["receipt"]
        self.assertTrue(conversation["created"])
        self.assertEqual(
            host.create_conversation(
                handoff_id, "digest-1", text, "project-1", self.workspace
            ),
            conversation,
        )

        host.fail_notify_after_commit = True
        self._assert_reason(
            "receipt_lost",
            host.new_thread_received,
            handoff_id,
            conversation["thread_id"],
            "digest-1",
        )
        reopened = self._host()
        inbox_answer = reopened.query_new_thread(handoff_id)
        self.assertEqual(inbox_answer["outcome"], "found")
        inbox = inbox_answer["receipt"]
        self.assertTrue(inbox["received"])
        self.assertEqual(reopened.read_inbox(handoff_id)["package_text"], text)
        self.assertEqual(
            [event["kind"] for event in reopened.events(handoff_id)],
            ["enqueue", "conversation_created", "inbox_received"],
        )
        self.assertEqual(host.counts, {"enqueue": 1, "create": 1, "notify": 1})
        self.assertEqual(host.query_enqueue(handoff_id)["receipt"], queued)

    def test_concurrent_threads_create_one_conversation(self) -> None:
        workers = 8
        hosts = [self._host() for _ in range(workers)]
        barrier = threading.Barrier(workers)
        results: list[tuple[dict, dict, dict] | None] = [None] * workers
        errors: list[str] = []
        text = '{"body":"thread replay"}'

        def worker(index: int) -> None:
            try:
                barrier.wait(timeout=30)
                host = hosts[index]
                queued = host.enqueue("h-thread", "digest-1", "session-1")
                conversation = host.create_conversation(
                    "h-thread", "digest-1", text, "project-1", self.workspace
                )
                inbox = host.new_thread_received(
                    "h-thread", conversation["thread_id"], "digest-1"
                )
                results[index] = (queued, conversation, inbox)
            except BaseException as exc:
                errors.append(f"{type(exc).__name__}: {exc}")

        threads = [
            threading.Thread(target=worker, args=(index,)) for index in range(workers)
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=60)
        self.assertEqual(errors, [])
        self.assertFalse(any(thread.is_alive() for thread in threads))
        self.assertTrue(all(result is not None for result in results))
        queued_ids = {result[0]["receipt_id"] for result in results if result is not None}
        create_ids = {result[1]["receipt_id"] for result in results if result is not None}
        thread_ids = {result[1]["thread_id"] for result in results if result is not None}
        inbox_ids = {result[2]["receipt_id"] for result in results if result is not None}
        self.assertEqual(len(queued_ids), 1)
        self.assertEqual(len(create_ids), 1)
        self.assertEqual(len(thread_ids), 1)
        self.assertEqual(len(inbox_ids), 1)
        self.assertEqual(len(self.host.list_conversations()), 1)
        self.assertEqual(len(self.host.list_inbox()), 1)
        self.assertEqual(
            [event["kind"] for event in self.host.events("h-thread")],
            ["enqueue", "conversation_created", "inbox_received"],
        )
        self.assertEqual(self.host.read_inbox("h-thread")["package_text"], text)

    def test_concurrent_spawned_processes_create_one_conversation(self) -> None:
        # Initialise the schema once, then have independent processes race the
        # same handoff id.  SQLite's immediate transaction + primary keys are
        # the dedupe authority, not this process's memory.
        self.host.close()
        ctx = multiprocessing.get_context("spawn")
        workers = 4
        barrier = ctx.Barrier(workers)
        queue = ctx.Queue()
        processes = [
            ctx.Process(
                target=_replay_process,
                args=(
                    str(self.db_path),
                    self.workspace,
                    "session-1",
                    "project-1",
                    "h-process",
                    "digest-1",
                    '{"body":"process replay"}',
                    barrier,
                    queue,
                ),
            )
            for _ in range(workers)
        ]
        for process in processes:
            process.start()
        try:
            results = [queue.get(timeout=60) for _ in range(workers)]
        finally:
            for process in processes:
                process.join(timeout=30)
                if process.is_alive():
                    process.kill()
                    process.join(timeout=5)
        self.assertEqual(
            [result for result in results if "error" in result], [], results
        )
        identities = {
            (result["enqueue"], result["create"], result["thread"], result["inbox"])
            for result in results
        }
        self.assertEqual(len(identities), 1, results)
        reopened = self._host()
        self.assertEqual(len(reopened.list_conversations()), 1)
        self.assertEqual(len(reopened.list_inbox()), 1)
        self.assertEqual(
            [event["kind"] for event in reopened.events("h-process")],
            ["enqueue", "conversation_created", "inbox_received"],
        )
        self.assertEqual(
            reopened.read_conversation("h-process")["package_text"],
            '{"body":"process replay"}',
        )

    def test_invalid_paths_and_arguments(self) -> None:
        self._assert_reason(
            "invalid_argument", IsolatedDSHHost, ":memory:", workspace=self.workspace,
            target_session_id="session-1",
        )
        self._assert_reason(
            "invalid_argument", IsolatedDSHHost, self.db_path, workspace="",
            target_session_id="session-1",
        )
        self._assert_reason(
            "invalid_argument", self.host.enqueue, "", "digest", "session-1"
        )
        self._assert_reason(
            "invalid_argument", self.host.readback, ""
        )
        self._assert_reason(
            "invalid_argument", self.host.set_armed, "yes"
        )


class IsolatedHostHandoffIntegrationTests(unittest.TestCase):
    """Use the real test_d_handoff fixtures, with no real desktop actions."""

    def setUp(self) -> None:
        self.fixture = d.DHandoffTests()
        self.fixture.setUp()
        self.addCleanup(self._cleanup_fixture)

    def _cleanup_fixture(self) -> None:
        try:
            self.fixture.tearDown()
        finally:
            self.fixture.doCleanups()

    def _host(self, name: str, **overrides) -> IsolatedDSHHost:
        kwargs = {
            "workspace": str(self.fixture.workspace),
            "target_session_id": "session-1",
            "project_id": d.PROJECT_ID,
            "clock": self.fixture.clock,
        }
        kwargs.update(overrides)
        return IsolatedDSHHost(self.fixture.root / name, **kwargs)

    def test_lost_receipts_restart_and_single_continuation(self) -> None:
        case, handoff_id = self.fixture.fresh_authorized_handoff("isolated-lost")
        runtime = case["runtime"]
        initial = D.read_handoff(runtime, handoff_id)
        assert initial is not None and initial.get("package")
        text = initial["package"]["text"]
        digest = initial["package_digest"]
        host = self._host("lost.sqlite3")
        adapter = DSHHandoffAdapter(
            runtime, host, owner="isolated-lost", lease_seconds=600.0
        )

        host.fail_enqueue_after_commit = True
        delivered = adapter.step(handoff_id)
        self.assertEqual(
            (delivered["action"], delivered["status"]),
            ("receipt_recovered", "dsh_received"),
            delivered,
        )
        host.fail_create_after_commit = True
        created = adapter.step(handoff_id)
        self.assertEqual(
            (created["action"], created["status"]),
            ("receipt_recovered", "created"),
            created,
        )
        host.fail_notify_after_commit = True
        notified = adapter.step(handoff_id)
        self.assertEqual(
            (notified["action"], notified["status"]),
            ("receipt_recovered", "new_thread_received"),
            notified,
        )

        self.assertEqual(host.counts, {"enqueue": 1, "create": 1, "notify": 1})
        self.assertEqual(
            [event["kind"] for event in host.events(handoff_id)],
            ["enqueue", "conversation_created", "inbox_received"],
        )
        conversation = host.read_conversation(handoff_id)
        inbox = host.read_inbox(handoff_id)
        self.assertIsNotNone(conversation)
        self.assertIsNotNone(inbox)
        assert conversation is not None and inbox is not None
        self.assertEqual(conversation["package_text"], text)
        self.assertEqual(inbox["package_text"], text)
        self.assertEqual(
            inbox["package_text_sha256"],
            hashlib.sha256(text.encode("utf-8")).hexdigest(),
        )
        self.assertEqual(
            host.query_enqueue(handoff_id)["receipt"]["package_digest"], digest
        )
        row = D.read_handoff(runtime, handoff_id)
        assert row is not None
        self.assertEqual(row["status"], "new_thread_received")
        self.assertEqual(row["new_thread_id"], conversation["thread_id"])

        # A new host handle over the same temporary file is the restart: the
        # created conversation, received body and query answers all survive.
        reopened = self._host("lost.sqlite3")
        self.assertEqual(reopened.read_conversation(handoff_id), conversation)
        self.assertEqual(reopened.read_inbox(handoff_id), inbox)
        restarted_adapter = DSHHandoffAdapter(
            runtime, reopened, owner="isolated-lost-restart", lease_seconds=600.0
        )
        continued = restarted_adapter.step(handoff_id)
        self.assertEqual(continued["status"], "continued", continued)
        state = C.read_c_state(runtime, "work")
        self.assertEqual(len(state["round"]["attempt_ids"]), 2)
        self.assertEqual(state["round"]["auto_continuations_used"], 1)
        self.assertEqual(state["attempt"]["attempt_id"], continued["attempt_id"])

        again = restarted_adapter.step(handoff_id)
        self.assertEqual(again["action"], "noop", again)
        self.assertEqual(again["status"], "continued", again)
        state_again = C.read_c_state(runtime, "work")
        self.assertEqual(
            state_again["round"]["attempt_ids"], state["round"]["attempt_ids"]
        )
        self.assertEqual(state_again["round"]["auto_continuations_used"], 1)
        self.assertEqual(
            [event["kind"] for event in reopened.events(handoff_id)],
            ["enqueue", "conversation_created", "inbox_received"],
        )

    def test_concurrent_replay_then_adapter_continues_once(self) -> None:
        case, handoff_id = self.fixture.fresh_authorized_handoff("isolated-replay")
        runtime = case["runtime"]
        row = D.read_handoff(runtime, handoff_id)
        assert row is not None and row.get("package")
        digest = row["package_digest"]
        text = row["package"]["text"]
        target = row["target"]["session_id"]
        project = row["project_id"]
        workspace = row["target"]["workspace"]

        workers = 6
        hosts = [self._host("replay.sqlite3") for _ in range(workers)]
        barrier = threading.Barrier(workers)
        results: list[tuple[dict, dict, dict] | None] = [None] * workers
        errors: list[str] = []

        def worker(index: int) -> None:
            try:
                barrier.wait(timeout=30)
                host = hosts[index]
                queued = host.enqueue(handoff_id, digest, target)
                conversation = host.create_conversation(
                    handoff_id, digest, text, project, workspace
                )
                inbox = host.new_thread_received(
                    handoff_id, conversation["thread_id"], digest
                )
                results[index] = (queued, conversation, inbox)
            except BaseException as exc:
                errors.append(f"{type(exc).__name__}: {exc}")

        threads = [
            threading.Thread(target=worker, args=(index,)) for index in range(workers)
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=60)
        self.assertEqual(errors, [])
        self.assertFalse(any(thread.is_alive() for thread in threads))
        self.assertTrue(all(result is not None for result in results))
        self.assertEqual(
            len({result[0]["receipt_id"] for result in results if result is not None}),
            1,
        )
        self.assertEqual(
            len({result[1]["thread_id"] for result in results if result is not None}),
            1,
        )

        view = self._host("replay.sqlite3")
        self.assertEqual(len(view.list_conversations()), 1)
        self.assertEqual(len(view.list_inbox()), 1)
        self.assertEqual(view.read_conversation(handoff_id)["package_text"], text)
        self.assertEqual(view.read_inbox(handoff_id)["package_text"], text)
        self.assertEqual(
            [event["kind"] for event in view.events(handoff_id)],
            ["enqueue", "conversation_created", "inbox_received"],
        )

        adapter = DSHHandoffAdapter(
            runtime, view, owner="isolated-replay", lease_seconds=600.0
        )
        result = adapter.drive(handoff_id, max_steps=8)
        self.assertEqual(result["status"], "continued", result)
        self.assertEqual(
            [item["status"] for item in result["trace"]],
            ["dsh_received", "created", "new_thread_received", "continued"],
            result,
        )
        state = C.read_c_state(runtime, "work")
        self.assertEqual(len(state["round"]["attempt_ids"]), 2)
        self.assertEqual(state["round"]["auto_continuations_used"], 1)
        self.assertEqual(state["attempt"]["attempt_id"], result["attempt_id"])
        self.assertEqual(
            [event["kind"] for event in view.events(handoff_id)],
            ["enqueue", "conversation_created", "inbox_received"],
        )
        self.assertEqual(
            [item["handoff_id"] for item in D.pending_wakes(runtime)
             if item["handoff_id"] == handoff_id],
            [],
        )

        again = adapter.step(handoff_id)
        self.assertEqual(again["action"], "noop", again)
        self.assertEqual(
            len(C.read_c_state(runtime, "work")["round"]["attempt_ids"]), 2
        )
        self.assertEqual(
            C.read_c_state(runtime, "work")["round"]["auto_continuations_used"], 1
        )

    def test_wrong_readback_target_and_workspace_block_before_host_action(self) -> None:
        variants = (
            ("target", {"target_session_id": "other-session"}, "readback_target_mismatch"),
            (
                "workspace",
                {"workspace": str(self.fixture.root / "other-workspace")},
                "readback_workspace_mismatch",
            ),
        )
        for variant, overrides, expected in variants:
            with self.subTest(variant=variant):
                case, handoff_id = self.fixture.fresh_authorized_handoff(
                    "isolated-wrong-" + variant
                )
                runtime = case["runtime"]
                host = self._host("wrong-" + variant + ".sqlite3", **overrides)
                adapter = DSHHandoffAdapter(
                    runtime,
                    host,
                    owner="isolated-wrong-" + variant,
                    lease_seconds=600.0,
                )
                step = adapter.step(handoff_id)
                self.assertEqual(step["action"], "blocked", step)
                self.assertEqual(step["reason"], expected, step)
                self.assertEqual(step["status"], "manual_review", step)
                self.assertEqual(host.events(), [])
                self.assertEqual(host.list_conversations(), [])
                self.assertEqual(host.list_inbox(), [])
                self.assertEqual(host.query_enqueue(handoff_id)["outcome"], "not_found")
                row = D.read_handoff(runtime, handoff_id)
                assert row is not None
                self.assertEqual(row["status"], "manual_review")
                self.assertEqual(row["manual_review_reason"], expected)


if __name__ == "__main__":
    unittest.main()
