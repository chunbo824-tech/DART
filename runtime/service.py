"""Opt-in single-user loopback scheduler. No model or desktop calls."""
import asyncio, contextlib, json, os, re, secrets, socket, subprocess as sp, sys, time
from pathlib import Path
from datetime import timedelta
from temporalio.client import Client
from temporalio.exceptions import WorkflowAlreadyStartedError
from temporalio.service import RPCError, RPCStatusCode
from temporalio.api.workflowservice.v1 import RegisterNamespaceRequest
from temporalio.worker import Worker
from google.protobuf.duration_pb2 import Duration
from deadline import Deadline
from control import HERE, HOME, STATE, PROJECTS, load, save, lock, ingest, command
from postgres_paths import postgres_root

def status(stage,**extra):
    save(STATE/"heartbeat.json",dict(stage=stage,pid=os.getpid(),time=time.time(),**extra))

def call(*args,**env):
    sp.run(args,check=True,timeout=150,stdin=sp.DEVNULL,stdout=sp.DEVNULL,stderr=sp.DEVNULL,
           env=dict(os.environ,**env),creationflags=sp.CREATE_NO_WINDOW)

def allocate():
    with contextlib.ExitStack() as stack:
        ports={}
        for default in "5432 7233 7234 7235 7239 7243 6933 6934 6935 6939 8000".split():
            for _ in range(100):
                s=stack.enter_context(socket.socket())
                port=15000+secrets.randbelow(16000)
                try:s.bind(("127.0.0.1",port))
                except OSError:continue
                ports[default]=str(port)
                break
            else:raise RuntimeError("PORTS")
        return ports

def owned(port,pid):
    # No credential is sent until the target process owns the loopback socket.
    netstat=Path(os.environ['SystemRoot'])/'System32/netstat.exe'
    output=sp.check_output([netstat,'-ano','-p','tcp'],timeout=10,creationflags=sp.CREATE_NO_WINDOW)
    for line in output.decode("ascii","ignore").splitlines():
        row=line.split()
        if len(row)==5 and row[1]=="127.0.0.1:"+port and row[2]=="0.0.0.0:0" and row[4]==str(pid):
            return True
    return False

@contextlib.contextmanager
def stack():
    with postgres_root(HOME) as home, contextlib.chdir(home):
        rel=home/"versions"/HERE.name
        pg=rel/"pg/bin"
        data=home/"temporal"
        data.mkdir(exist_ok=True)
        if data.is_junction() or data.is_symlink():raise ValueError("LINK")
        with contextlib.chdir(data):
            port=allocate()
            password=Path("pg-local")
            if not password.exists():
                if Path("db").exists(): raise RuntimeError("PG_SECRET_MISSING")
                password.write_text(secrets.token_hex(32),encoding="ascii")
            pw=password.read_text(encoding="ascii")
            if not re.fullmatch("[0-9a-f]{64}",pw):raise ValueError("PG_SECRET")
            if not Path("db/PG_VERSION").exists():
                status("initdb")
                call(pg/"initdb.exe","-D","db","-U","temporal","--pwfile="+str(data/password),
                     "-A","scram-sha-256","--locale=C","-E","UTF8")
            if Path("db/postmaster.pid").exists():raise RuntimeError("PG_ALREADY_RUNNING")
            status("postgres")
            call(pg/"pg_ctl.exe","-D","db","-l","pg.log","-o","-h 127.0.0.1 -p "+port["5432"],"-w","start")
            try:
                pgpid=int(Path("db/postmaster.pid").read_text().splitlines()[0])
                if not owned(port["5432"],pgpid):raise RuntimeError("PG_IDENTITY")
                sql=rel/"temporal/temporal-sql-tool.exe"
                status("schema")
                for db,name in [("temporal","temporal"),("temporal_visibility","visibility")]:
                    for idx,step in enumerate([["create"],["setup","-v","0.0"],["update","-d",str(rel/"temporal/schema"/name/"versioned")]]):
                        stamp=Path(f"{name}-{idx}.done")
                        if stamp.exists():continue
                        call(sql,"--plugin","postgres12","-p",port["5432"],"-u","temporal","--db",db,*step,SQL_PASSWORD=pw)
                        stamp.write_text("1.33.0")
                source=(rel/"temporal/server.yaml").read_text(encoding="utf8")
                source=re.sub(r"  pprof:.*?  metrics:","  metrics:",source,flags=re.S)
                source=source.split("dynamicConfigClient:")[0]
                for key,v in port.items():source=source.replace(key,v)
                if source.count('password: "temporal"')!=2:raise RuntimeError("TEMPLATE")
                source=source.replace('password: "temporal"',f'password: "{pw}"')
                Path("server.yaml").write_text(source,encoding="utf8")
                status("temporal")
                server=sp.Popen([rel/"temporal/temporal-server.exe","--config-file","server.yaml","--allow-no-auth","start"],
                    stdin=sp.DEVNULL,stdout=sp.DEVNULL,stderr=sp.DEVNULL,creationflags=sp.CREATE_NO_WINDOW)
                try:
                    for _ in range(90):
                        if server.poll()!=None:raise RuntimeError("SERVER_EXIT")
                        if owned(port["7233"],server.pid):break
                        time.sleep(1)
                    else:raise RuntimeError("SERVER_START")
                    yield server,"127.0.0.1:"+port["7233"]
                finally:
                    if server.poll()==None:server.terminate()
                    server.wait(timeout=20)
            finally:
                Path("server.yaml").unlink(missing_ok=True)
                call(pg/"pg_ctl.exe","-D","db","-m","fast","-w","stop")

async def manage(server,address):
    client=None
    for _ in range(60):
        if server.poll()!=None:raise RuntimeError("SERVER_EXIT")
        try:
            client=await Client.connect(address,namespace="dart")
            try:
                await client.workflow_service.register_namespace(RegisterNamespaceRequest(namespace="dart",
                    workflow_execution_retention_period=Duration(seconds=604800)),rpc_timeout=timedelta(seconds=4))
            except RPCError as e:
                if e.status!=RPCStatusCode.ALREADY_EXISTS:raise
            break
        except Exception:await asyncio.sleep(1)
    else:raise RuntimeError("NAMESPACE")
    queue="dart-windows-v1"
    running=set()
    async with Worker(client,task_queue=queue,workflows=[Deadline]):
        while not (STATE/"stop").exists():
            if server.poll()!=None:raise RuntimeError("SERVER_EXIT")
            if not await client.service_client.check_health(timeout=timedelta(seconds=6)):
                raise RuntimeError("SERVICE_UNHEALTHY")
            errors=[]
            for key,b in load(PROJECTS,{}).items():
                a=b.get("active")
                if not a or b["readOnly"]:continue
                try:
                    if a["run"] not in running:
                        try:
                            await client.start_workflow(Deadline.run,a["deadline"],id="dart-"+a["run"],
                                task_queue=queue,id_reuse_policy=WorkflowIDReusePolicy.REJECT_DUPLICATE,
                                rpc_timeout=timedelta(seconds=8))
                        except WorkflowAlreadyStartedError:pass
                        running.add(a["run"])
                    # Only the authoritative local binding can cause a ledger operation.
                    # A foreign Temporal signal or workflow result is never authorization.
                    await asyncio.to_thread(command,dict(action="sync",id=key))
                    if time.time()>=a["deadline"]:
                        await asyncio.to_thread(command,dict(action="expire",id=key,run=a["run"]))
                except Exception as e: errors.append(type(e).__name__)
            status("worker",errors=errors)
            await asyncio.sleep(5)

if __name__=="__main__":
    from temporalio.common import WorkflowIDReusePolicy
    with lock("scheduler"):
        try:
            status("starting")
            with stack() as params:asyncio.run(manage(*params))
            status("stopped")
        except Exception as e:
            status("failed",error=str(e) if re.fullmatch("[A-Z_]+",str(e)) else type(e).__name__)
            sys.exit(1)
