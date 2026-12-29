"""Windows only. Observe gRPC GOAWAY on disposable, local Temporal channels."""
import asyncio
import json
import sys
import time
from contextlib import suppress, AsyncExitStack
from datetime import timedelta
from pathlib import Path
from unittest.mock import patch

import service as s


def log(**values):
    print(json.dumps(dict(seconds=round(time.monotonic()-start, 3), **values)), flush=True)


async def route(reader, writer, port, label):
    # This fixture forwards only its own health checks. Record frame headers only.
    other, upstream = await asyncio.open_connection("127.0.0.1", port)
    async def send():
        try:
            with suppress(ConnectionError):
                while data := await reader.read(65536):
                    upstream.write(data)
                    await upstream.drain()
        finally:
            upstream.close()

    task = asyncio.create_task(send())
    try:
        with suppress(asyncio.IncompleteReadError, ConnectionError):
            while True:
                head = await other.readexactly(9)
                data = await other.readexactly(int.from_bytes(head[:3], 'big'))
                if head[3] == 7:
                    log(client=label, event="GOAWAY", code=int.from_bytes(data[4:8], 'big'))
                writer.write(head+data)
                await writer.drain()
    finally:
        task.cancel()
        upstream.close()
        writer.close()


async def probe(port, label, duration):
    proxy = await asyncio.start_server(
        lambda r,w: route(r, w, port, label), "127.0.0.1", 0
    )
    async with AsyncExitStack() as managers:
        managers.callback(proxy.abort_clients)
        managers.callback(proxy.close)
        endpoint = "127.0.0.1:" + str(proxy.sockets[0].getsockname()[1])
        client = await s.Client.connect(endpoint, namespace="dart")
        if label != "probe-only":
            await managers.enter_async_context(s.Worker(client,task_queue="rot-"+label,workflows=[s.Deadline]))
        if label == "runtime" and hasattr(s, "health_client"):
            client = await s.health_client(endpoint)
        deadline = time.monotonic()+duration
        success = failures = 0
        while time.monotonic() < deadline:
            before = time.monotonic()
            try:
                if label == "runtime":
                    error = await s.health(client)
                    if error:
                        failures += 1
                        log(client=label,event=error)
                        await asyncio.sleep(1)
                        continue
                else:
                    assert await client.service_client.check_health(
                        timeout=timedelta(seconds=6), retry=label=="sdk-retry")
                success += 1
                if time.monotonic()-before > .08:
                    log(client=label, event="slow", latency=round(time.monotonic()-before, 3))
            except s.RPCError as e:
                failures += 1
                log(client=label,event=e.status.name,detail=e.message[:150])
            await asyncio.sleep(3)
        log(client=label,event="done",success=success,failures=failures)
        return failures


async def check(server, address):
    port = int(address.split(":")[1])
    for _ in range(40):
        try:
            client = await s.Client.connect(address, namespace="dart")
            if await client.service_client.check_health(timeout=timedelta(seconds=4)):
                break
        except (RuntimeError, s.RPCError):
            pass
        await asyncio.sleep(1)
    else:
        raise RuntimeError("health timeout")
    log(event="ready",age=age)
    try:
        await client.workflow_service.register_namespace(s.RegisterNamespaceRequest(namespace="dart",
            workflow_execution_retention_period=s.Duration(seconds=604800)),timeout=timedelta(seconds=5))
    except s.RPCError as e:
        if e.status != s.RPCStatusCode.ALREADY_EXISTS:raise
    results = await asyncio.gather(*(probe(port, label, duration)
        for label in ["default", "sdk-retry", "probe-only", "runtime"]))
    assert server.poll() is None
    if "verify" in sys.argv:
        assert hasattr(s,"health_client") and results[0] and not results[-1], results


if __name__ == "__main__":
    assert s.HOME.resolve()==Path(sys.argv[1]).resolve() and (s.HOME/"isolated.flag").is_file()
    assert not s.PROJECTS.exists()
    age, duration = map(int, sys.argv[2:4])
    assert 3 <= age <= 600 and 10 <= duration <= 1800
    start = time.monotonic()
    write = Path.write_text
    def shortened(path, data, *args, **kwargs):
        if path.name == "server.yaml":
            write(path.with_name("rotation.yaml"), f"frontend.keepAliveMaxConnectionAge:\n  - value: {age}s\n", encoding="utf8")
            data += '\ndynamicConfigClient:\n  filepath: "rotation.yaml"\n  pollInterval: "10s"\n'
        return write(path, data, *args, **kwargs)
    with s.lock("scheduler"):
        with patch.object(Path,"write_text",shortened),s.stack() as params:
            asyncio.run(check(*params),loop_factory=asyncio.SelectorEventLoop)
        s.status("stopped")
    log(event="stopped")
