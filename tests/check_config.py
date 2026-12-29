import json, sys, os, subprocess, tempfile, threading, queue
from pathlib import Path
root=Path(__file__).resolve().parents[1]
sys.path[:0]=[str(root/'runtime'),str(root/'dart-core')]
from codex_config import plan
from dart_core.codex_hooks import write_hook_config

def rejected(fn,*args):
    try: fn(*args)
    except ValueError:return
    raise AssertionError("accepted conflict")

with tempfile.TemporaryDirectory(prefix="DART 中文 ' ",dir=os.getenv("DART_TEST_PARENT")) as d:
    home=Path(d)
    write_hook_config(home/'spool',home/'generated.json')
    gen=(home/'generated.json').read_bytes()
    user=b'{"hooks":{"PreToolUse":[{"hooks":[{"type":"command","command":"echo keep"}]}]}}'
    cfg=b'# keep\n[mcp_servers.existing]\ncommand="existing"\nenabled=false\n'
    mcp=b'[mcp_servers.dsh_bridge]\ncommand="isolated-placeholder"\nenabled=false'
    p=plan(user,cfg,gen,mcp)
    assert p.check((user,cfg))==p.after
    assert p.rollback(p.after)==(user,cfg)
    assert plan(*p.after,gen,mcp,p)==p
    rejected(plan,b'{"custom":true}',cfg,gen,mcp)
    assert json.loads(p.after[0])['hooks']['PreToolUse'][0]==json.loads(user)['hooks']['PreToolUse'][0]
    rejected(plan,b'{"hooks":{},"hooks":{}}',cfg,gen,mcp)
    rejected(plan,b'{',cfg,gen,mcp)
    rejected(plan,user,b'[broken',gen,mcp)
    rejected(plan,gen,cfg,gen,mcp)
    rejected(plan,user,cfg+mcp,gen,mcp)
    rejected(p.check,(user+b' ',cfg))
    rejected(p.rollback,(p.after[0],p.after[1]+b'# edit'))
    print('PASS preview and conflict checks')
    (home/'hooks.json').write_bytes(p.after[0])
    (home/'config.toml').write_bytes(p.after[1])
    env={k:v for k,v in os.environ.items() if not k.startswith(('CODEX_','DSH_','OPENAI_'))}
    env['CODEX_HOME']=d
    env['HOME']=d
    env['RUST_LOG']='error'

    exe=sys.argv[1]
    if not Path(exe).is_absolute():raise ValueError('absolute executable required')

    proc=subprocess.Popen([exe,'app-server','--stdio'],env=env,cwd=root,stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True,encoding='utf8')

    q=queue.Queue()
    def err():
        for i,line in enumerate(proc.stderr):
            if i<3 and line.startswith("Error:"):print(line[:750])
    threading.Thread(target=err,daemon=True).start()
    def reader():
        for line in proc.stdout:q.put(json.loads(line))
        q.put({'quit':True})
    threading.Thread(target=reader,daemon=True).start()
    def send(method,params,id=None):
        req=dict(method=method,params=params)
        if id:req['id']=id
        proc.stdin.reconfigure(newline='\n')
        proc.stdin.write(json.dumps(req)+'\n')
        proc.stdin.flush()
        if id:
            while True:
                reply=q.get(timeout=12)

                if 'quit' in reply:raise RuntimeError(proc.wait(timeout=3))
                if reply.get('id')==id:
                    if 'error' in reply: raise RuntimeError(reply['error'])
                    return reply['result']
    try:
        send('initialize',dict(clientInfo=dict(name='dart_probe',version='0.1.0'),capabilities=dict(experimentalApi=True)),1)
        send('initialized',{})
        response=send('hooks/list',{'cwds':[d]},2)
        raw=json.dumps(response)
        print('hooks/list',len(raw),response['data'][0]['warnings'])
        from collections import Counter
        from dart_core.codex_hooks import read_hook_spool
        from concurrent.futures import ThreadPoolExecutor
        data=response['data'][0]
        assert not data['warnings']
        expected=Counter()
        for event,groups in json.loads(gen)['hooks'].items():
            for group in groups:
                for h in group['hooks']:
                    expected[(event[0].lower()+event[1:],h['commandWindows'])]+=1
        expected[('preToolUse','echo keep')]+=1
        actual=Counter((h['eventName'],h['command']) for h in data['hooks'])
        assert actual==expected, (len(actual),len(expected))
        print('Exact matches',len(actual))
        import base64
        cmd=next(h['command'] for h in data['hooks'] if 'codex_hooks.py' in h['command'])
        encoded=base64.b64encode(cmd.encode('utf-16-le')).decode('ascii')
        def submit(i):
            payload=dict(hook_event_name='PreToolUse',session_id='sess',turn_id='turn',tool_use_id='test-'+str(i%50),tool_name='shell')
            subprocess.run(['powershell.exe','-NoProfile','-NonInteractive','-EncodedCommand',encoded],cwd=home,env=env,input=json.dumps(payload).encode(),check=True,timeout=30,capture_output=True)
        with ThreadPoolExecutor(max_workers=5) as pool:
            list(pool.map(submit,reversed(range(100))))
        rows=list(read_hook_spool(home/'spool'))
        print('100 events',len(rows),'stored')
        assert len(rows)==len(set(k for k,_ in rows))==100
        sys.path.insert(0,str(root/'dart-core/tests'))
        from test_codex_events import make_plan,LocalRuntime,ingest_observation
        ws=home/'project'
        ws.mkdir()
        for phase in range(2):
            rt=LocalRuntime(home/'test.sqlite',ws)
            try:
                if phase==0:
                    rt.load_plan('plan-load',make_plan())
                    worker=rt.start_worker('worker-1','work')
                    initial=len(rt.store.events())
                before_replay=rt.store.events()
                if phase:print('on reopen', [r['type'] for r in before_replay[initial+100:]])
                batch=list(read_hook_spool(home/'spool'))
                for key,event in (reversed(batch) if phase else batch):
                    ingest_observation(rt,task_id='work',attempt_id=worker['attempt_id'],candidate_generation=1,
                        run_id='run-1',source='codex-hook',observation_id=key,event=event)
                print('phase',phase,'new ledger events vs baseline',len(rt.store.events())-initial)
                observed=[r for r in rt.store.events() if r['source']=='codex-hook']
                assert len(observed)==100
                assert all(r['type']=='codex.PreToolUse' and not r['changes'] for r in observed)
                if phase:
                    assert rt.store.events()==before_replay
                    assert observed==original
                else:
                    assert len(rt.store.events())==initial+100
                    original=observed
            finally:rt.close()
        assert {x[1]['tool_use_id'] for x in rows}=={'test-'+str(i) for i in range(50)}
        assert 'codex_hooks.py' in raw and 'echo keep' in raw
        print('PASS from CODEX_HOME')
    finally:
        proc.terminate()
        proc.wait(10)
