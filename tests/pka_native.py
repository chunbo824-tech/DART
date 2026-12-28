import os,sys,tempfile,zipfile,secrets,socket,time,subprocess as sp,asyncio,json,re
from pathlib import Path
from temporalio.client import Client
base=Path.cwd()
bin=Path(sys.argv[1])
cli=sys.argv[2]
def port():
 for x in range(100):
  p=str(15000+secrets.randbelow(16000))
  if p in used:continue
  with socket.socket() as s:
   try:s.bind(('127.0.0.1',int(p)))
   except OSError:continue
   used.add(p)
   return p
 raise RuntimeError('port')
used=set()
def call(*args,**kw):
 if str(args[0]).endswith("pg_ctl.exe"):
  return sp.run(args,check=True,stdin=sp.DEVNULL,stdout=sp.DEVNULL,stderr=sp.DEVNULL,timeout=90)
 r=sp.run(args,stdout=sp.PIPE,stderr=sp.STDOUT,timeout=90,**kw)
 if r.returncode: raise RuntimeError(r.stdout[-750:].decode(errors='replace').replace(pw,'***'))
 return r.stdout.decode(errors='replace')
pw=secrets.token_hex(20)
async def check(i):
 c=await Client.connect(addr,namespace='dart')
 if not i:
  h=await c.start_workflow('Probe',id='persist',task_queue='probe')
  await h.signal('test','marker')
 h=c.get_workflow_handle('persist')
 events=[e async for e in h.fetch_history_events()]
 assert any(b'marker' in e.SerializeToString() for e in events)
 return (await h.describe()).run_id
import contextlib
sys.path.insert(0, str(Path(__file__).resolve().parents[1]/'runtime'))
from postgres_paths import postgres_root
with tempfile.TemporaryDirectory(prefix="清衡 临时目录 ") as tmp, postgres_root(tmp) as alias, contextlib.chdir(alias):
 import shutil
 shutil.copytree(bin.parent,'pg')
 bin=alias/'pg/bin'
 src=zipfile.ZipFile(base/'source.zip')
 for f in src.namelist():
  if f.startswith('temporal-1.33.0/schema/postgresql/v12/'):src.extract(f)
 z=zipfile.ZipFile(base/'temporal_1.33.0_windows_amd64.zip')
 z.extract('config/dynamicconfig/development-sql.yaml')
 cfg=z.read('config/development-postgres12.yaml').decode().replace('password: "temporal"',f'password: "{pw}"')
 cfg=re.sub('  pprof:.*?  metrics:', '  metrics:',cfg,flags=re.S)
 ports={p:port() for p in '5432 7233 7234 7235 7239 7243 6933 6934 6935 6939 8000'.split()}
 for p,v in ports.items():cfg=cfg.replace(p,v)
 addr='127.0.0.1:'+ports['7233']
 Path('server.yaml').write_text(cfg)
 Path('pw').write_text(pw)
 call(bin/'initdb.exe','-D','db','-U','temporal','--pwfile='+str(alias/'pw'),'-A','scram-sha-256','--locale=C','-E','UTF8')
 ids=[]
 try:
  for i in range(2):
   call(bin/'pg_ctl.exe','-D','db','-l','pg.log','-o','-h 127.0.0.1 -p '+ports['5432'],'-w','start')
   try:
    if not i:
     for db,name in [('temporal','temporal'),('temporal_visibility','visibility')]:
      for cmd in [['create'],['setup','-v','0.0'],['update','-d','temporal-1.33.0/schema/postgresql/v12/'+name+'/versioned']]:
       call(base/'temporal-sql-tool.exe','--plugin','postgres12','-p',ports['5432'],'-u','temporal','--db',db,*cmd,env=dict(os.environ,SQL_PASSWORD=pw))
    with open('srv.log','wb') as log:
     proc=sp.Popen([base/'temporal-server.exe','--config-file','server.yaml','--allow-no-auth','start'],stdout=log,stderr=log)
     try:
      for _ in range(65):
       if proc.poll()!=None:raise RuntimeError('server exited')
       try:call(cli,'operator','cluster','health','--address',addr);break
       except RuntimeError:time.sleep(1)
      if not i:call(cli,'operator','namespace','create','dart','--address',addr)
      time.sleep(5)
      ids.append(asyncio.run(asyncio.wait_for(check(i),45)))
     except Exception:
      print(Path('srv.log').read_text(errors='replace')[-800:].replace(pw,'***'));raise
     finally:proc.kill();proc.wait()
   finally:call(bin/'pg_ctl.exe','-D','db','-m','fast','-w','stop')
  assert ids[0] and ids[0]==ids[1]
  result=dict(chineseRoot=not tmp.isascii(),dataVerified=(Path(tmp)/'db/PG_VERSION').is_file(),runIds=ids,signalPersisted=True,postgres=call(bin/'postgres.exe','--version').strip(),server='1.33.0',worker=False)
  (base/'native-zh-restart.json').write_text(json.dumps(result))
  print(result)
 finally:os.chdir(base)
