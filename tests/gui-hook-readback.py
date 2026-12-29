import json, sys, os, subprocess, tempfile, threading, queue
from pathlib import Path
root=Path(__file__).resolve().parents[1]
with tempfile.TemporaryDirectory(prefix="DART 中文 ' ",dir=os.getenv("DART_TEST_PARENT")) as d:
    home=Path(d)
    gen=Path(sys.argv[2]).read_bytes()
    (home/'hooks.json').write_bytes(gen)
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
        data=response['data'][0]
        assert not data['warnings']
        expected=Counter()
        for event,groups in json.loads(gen)['hooks'].items():
            for group in groups:
                for h in group['hooks']:
                    expected[(event[0].lower()+event[1:],h['commandWindows'])]+=1
        actual=Counter((h['eventName'],h['command']) for h in data['hooks'])
        assert actual==expected and len(actual)==8, (list(actual.keys())[0],sorted(x[0] for x in expected),sorted(x[0] for x in actual))
        print('PASS actual 8 GUI hooks', sorted(k[0] for k in actual))
    finally:
        proc.terminate()
        proc.wait(10)
