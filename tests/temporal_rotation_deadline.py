"""Run a real deadline across the normal five-minute frontend rotation.

Use only a stopped disposable test installation. There is no DART binding,
no model, and no change to the server configuration or connection lifetime.
"""
import asyncio
import json
import os
import sys
import time
import uuid
from datetime import timezone
from pathlib import Path

import service as s
from temporalio.common import WorkflowIDReusePolicy


async def exercise(server, address, duration):
    stop = s.STATE / "stop"
    worker = asyncio.create_task(s.supervise(server, address))
    try:
        for _ in range(90):
            if worker.done():
                await worker
                raise AssertionError("Worker exited early")
            if s.load(s.STATE / "heartbeat.json")["stage"] == "worker":
                break
            await asyncio.sleep(1)
        else:
            raise TimeoutError("Worker startup")
        name = "isolated-rotation-" + uuid.uuid4().hex
        client = await s.Client.connect(address, namespace="dart")
        due = time.time() + duration
        handle = await client.start_workflow(
            s.Deadline.run, due, id=name, task_queue="dart-windows-v1",
            id_reuse_policy=WorkflowIDReusePolicy.REJECT_DUPLICATE,
            rpc_timeout=s.timedelta(seconds=8))
        print(json.dumps(dict(start=time.time(), due=due, pid=os.getpid(), server=server.pid,
                              workflow=name, run=handle.first_execution_run_id)), flush=True)
        samples = []
        while time.time() < due + 2:
            assert not worker.done() and server.poll() is None
            hb = s.load(s.STATE / "heartbeat.json")
            assert hb["pid"] == os.getpid() and time.time()-hb["time"] < 30 and not hb.get("errors")
            samples.append(hb["stage"])
            await asyncio.sleep(2)
        # Use a fresh reader to prove persisted workflow identity and result.
        reader = await s.Client.connect(address, namespace="dart")
        run = reader.get_workflow_handle(name, run_id=handle.first_execution_run_id)
        result = await asyncio.wait_for(run.result(), 30)
        detail = await run.describe()
        events = [e async for e in run.fetch_history_events()]
        assert detail.run_id == handle.first_execution_run_id and result == due
        assert sum(e.HasField("timer_fired_event_attributes") for e in events) == 1
        assert sum(e.HasField("workflow_execution_completed_event_attributes") for e in events) == 1
        fired = next(e.event_time.ToDatetime(tzinfo=timezone.utc).timestamp() for e in events
                     if e.HasField("timer_fired_event_attributes"))
        assert due-.05 <= fired < due+30
        incidents = [e["detail"] for e in s.load(s.STATE/"service-incidents.json",[])
                     if e.get("pid")==os.getpid()]
        print(json.dumps(dict(fired=fired,lateSeconds=round(fired-due,3),states=sorted(set(samples)),
                              samples=len(samples),incidents=incidents,matchedRun=detail.run_id,
                              timers=1,completions=1)), flush=True)
        if hasattr(s,"health_client"):
            assert not incidents
    finally:
        stop.touch()
        await asyncio.wait_for(worker, 60)


if __name__ == "__main__":
    root = Path(sys.argv[1]).resolve()
    assert s.HOME.resolve()==root and (root/"isolated.flag").is_file()
    assert not s.PROJECTS.exists() and not (root/"temporal/db/postmaster.pid").exists()
    assert s.load(s.STATE/"heartbeat.json")["stage"] == "stopped"
    with s.lock("scheduler"):
        (s.STATE/"stop").unlink(missing_ok=True)
        with s.stack() as params:
            asyncio.run(exercise(*params, 355))
        s.status("stopped")
    print("PASS timer, one persisted completion, normal stop")
