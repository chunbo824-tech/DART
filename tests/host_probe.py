import os, json, subprocess, sys, socket, time, shutil, tempfile
from pathlib import Path
source=Path(sys.argv[1]).resolve()
install=Path(os.environ["LOCALAPPDATA"])/"Programs/DeepSeek Harness"
cli=install/"resources/app.asar/dsh/node_modules/@deepseek-ai/dsh/lib/bin.js"
with tempfile.TemporaryDirectory(prefix="dart-host-") as tmp:
    root=Path(tmp)
    profile=root/"profiles/check"
    profile.parent.mkdir()
    shutil.copytree(source,profile,symlinks=True,ignore=shutil.ignore_patterns("store"))
    package=json.loads((profile/"package.json").read_text())
    package["dsh"]={"profile":{"bundles":["@deepseek-ai/dsh-base","@deepseek-ai/dsh-web-app","dsh-subagent-bridge","dsh-codex-quota-handoff"]}}
    (profile/"package.json").write_text(json.dumps(package))
    with socket.socket() as s:
        s.bind(("127.0.0.1",0))
        port=s.getsockname()[1]
    probe=profile/"inspect.mjs"
    proof=root/"proof.json"
    probe.write_text("""import {writeFileSync} from 'node:fs'
export const name='dart-readonly-check'
export const inject=['tools']
export function apply(ctx){
 const t=setInterval(()=>{
  const tools=ctx.get('tools')
  let quota=false
  try { quota=!!tools.get?.('quota_handoff_status') || !!tools.getAll?.().some(x=>x.name==='quota_handoff_status') } catch {}
  writeFileSync(process.env.DART_CHECK,JSON.stringify({quota,methods:Object.getOwnPropertyNames(Object.getPrototypeOf(tools))}))
 },500)
 ctx.on('dispose',()=>clearInterval(t))
}
""")
    (profile/"cordis.patch.yml").write_text(f"""- id: subagent-bridge
  config:
    port: {port}
    dashboard: false
    workersFile: {json.dumps(str(root/'workers.json'))}
    endpointFile: {json.dumps(str(root/'endpoint.json'))}
    codexDesktop:
      enabled: false
- id: codex-quota-handoff
  config:
    enabled: true
    allowHookSetup: false
    advisor:
      enabled: false
- insert:
    - id: dart-readonly-check
      name: ./inspect.mjs
""")
    env={k:v for k,v in os.environ.items() if not k.startswith(('DSH_','CODEX_'))}
    env.update(ELECTRON_RUN_AS_NODE='1',DSH_HOME=tmp,CODEX_HOME=str(root/'codex'),DSH_TELEMETRY_DISABLED='1',DO_NOT_TRACK='1',DSH_PERMISSION_MODE='read-only',DART_CHECK=str(proof))
    with open(root/'host.log','wb') as log:
        child=subprocess.Popen([install/'DeepSeek Harness.exe',cli,'--profile','check','--host','127.0.0.1','--port','0','--no-open'],cwd=profile,env=env,stdout=log,stderr=log,creationflags=subprocess.CREATE_NO_WINDOW)
        try:
            state={}
            for _ in range(40):
                time.sleep(1)
                if child.poll()!=None:break
                if proof.exists():
                    state=json.loads(proof.read_text())
                    if state['quota'] and (root/'endpoint.json').exists():
                        with socket.create_connection(('127.0.0.1',port),timeout=2):pass
                        print('PASS bridge endpoint and quota tool registered')
                        break
            else: print('timeout',state)
            if not state.get('quota') or not (root/'endpoint.json').exists():
                import re
                print([re.sub(r'[^a-zA-Z0-9 ./_-]',' ',x)[:140] for x in (root/'host.log').read_text(errors='replace').splitlines() if 'token' not in x.lower() and re.search('error|failed|Cannot',x,re.I)][:5])
                raise RuntimeError('registration incomplete')
        finally:
            if child.poll()==None:
                subprocess.run(['taskkill.exe','/PID',str(child.pid),'/T','/F'],check=True,stdout=subprocess.DEVNULL)
                child.wait()
