"""Run only against a disposable copy of the Windows runtime."""
from pathlib import Path
import sys,asyncio
from unittest.mock import patch
import service as s
assert s.HOME.resolve()==Path(sys.argv[1]).resolve() and (s.HOME/'isolated.flag').exists()
assert not s.PROJECTS.exists()
original=s.health
async def test(server,address):
    counter=0
    calls=0
    real=s.manage
    async def manage(*args):
        nonlocal calls
        calls+=1
        return await real(*args)
    async def fault(client):
        nonlocal counter
        counter+=1
        assert await original(client) is None
        if counter in (1,3,4,5):
            with patch.object(client.service_client,'check_health',side_effect=s.RPCError('test',s.RPCStatusCode.CANCELLED,b'')):
                return await original(client)
        if counter==6:
            assert calls==2
            (s.STATE/'stop').touch()
        return None
    with patch.object(s,'health',fault),patch.object(s,'manage',manage):
        await asyncio.wait_for(s.supervise(server,address),180)
    assert counter==6 and calls==2 and server.poll() is None
    assert s.load(s.STATE/'heartbeat.json')['stage']=='worker'
    print('PASS real Temporal, 4 injected cancellations, 2 worker instances, one server, explicit stop',flush=True)
with s.lock('scheduler'):
    with s.stack() as params:asyncio.run(test(*params))
    s.status('stopped')
