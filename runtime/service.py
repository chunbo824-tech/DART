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
from postmaster import check_postmaster
from temporal_schema import migrate, snapshot

def status(stage,**extra):
    # Windows readers can briefly deny replacement while the dashboard refreshes.
    for delay in (.02,.05,.1,.2,.4,.8,None):
        try:
            save(STATE/"heartbeat.json",dict(stage=stage,pid=os.getpid(),time=time.time(),**extra))
            return
        except PermissionError as exc:
            if delay is None or getattr(exc,"winerror",None) not in (5,32,33):raise
            time.sleep(delay)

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
            if check_postmaster(pg,Path("db")):
                record_incident("reconnecting","PG_RECOVERY",1,0)
            status("postgres")
            call(pg/"pg_ctl.exe","-D","db","-l","pg.log","-o","-h 127.0.0.1 -p "+port["5432"],"-w","start")
            try:
                pgpid=int(Path("db/postmaster.pid").read_text().splitlines()[0])
                if not owned(port["5432"],pgpid):raise RuntimeError("PG_IDENTITY")
                sql=rel/"temporal/temporal-sql-tool.exe"
                status("schema")
                for db,name in [("temporal","temporal"),("temporal_visibility","visibility")]:
                    def run_sql(*step):
                        call(sql,"--plugin","postgres12","-p",port["5432"],"-u","temporal","--db",db,*step,SQL_PASSWORD=pw)
                    for idx,step in enumerate([["create"],["setup","-v","0.0"]]):
                        stamp=Path(f"{name}-{idx}.done")
                        if stamp.exists():continue
                        run_sql(*step)
                        stamp.write_text("1.33.0")
                    stamp=Path(f"{name}-2.done")
                    if not stamp.exists():
                        directory=rel/"temporal/schema"/name/"versioned"
                        def update(target):
                            if (STATE/"stop").exists():
                                raise RuntimeError("STOP_REQUESTED")
                            status("schema",database=name,target=target)
                            run_sql("update","-d",str(directory),"-v",target)
                        report=migrate(directory,lambda: snapshot(pg,port["5432"],db,pw),
                                       update)
                        save(STATE/f"schema-{name}.json",report)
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

TRANSIENT={RPCStatusCode.CANCELLED, RPCStatusCode.UNAVAILABLE, RPCStatusCode.DEADLINE_EXCEEDED}

def record_incident(stage,reason,count,delay):
    # Fixed fields only. Never log RPC messages, credentials or project payloads.
    item=dict(stage=stage,detail=reason,retry=count,retryIn=delay,pid=os.getpid(),time=time.time())
    path=STATE/"service-incidents.json"
    try:
        history=load(path,[])
        save(path,(history[-99:] if isinstance(history,list) else [])+[item])
    except (ValueError,OSError):
        pass
    status(stage,detail=reason,retry=count,retryIn=delay)

async def pause(seconds):
    for _ in range(seconds*4):
        if (STATE/"stop").exists():return False
        await asyncio.sleep(.25)
    return not (STATE/"stop").exists()

async def health(client):
    try:
        ok=await client.service_client.check_health(timeout=timedelta(seconds=6))
        return None if ok else "health NOT_SERVING"
    except RPCError as exc:
        if exc.status not in TRANSIENT:raise
        return "health "+exc.status.name

async def health_client(address):
    # Temporal rotates frontend connections. A long poll can keep a draining
    # HTTP/2 channel alive, cancelling the next unary call on that channel.
    # Keep the probe on a separate reusable connection, with no hidden retries.
    return await Client.connect(address, namespace="dart")

async def supervise(server,address):
    # Keep the DB and server alive during transport recovery. A fresh worker
    # always uses the persisted run ID with REJECT_DUPLICATE.
    failures=0
    while not (STATE/"stop").exists():
        started=time.monotonic()
        try:
            await manage(server,address)
            return
        except RPCError as exc:
            if exc.status not in TRANSIENT:raise
            reason="worker "+exc.status.name
        except RuntimeError as exc:
            if str(exc) not in ("HEALTH_RECONNECT","NAMESPACE"):raise
            if str(exc)=="NAMESPACE" and isinstance(exc.__cause__,RPCError) and exc.__cause__.status not in TRANSIENT:raise
            reason=str(exc)
        if server.poll() is not None:raise RuntimeError("SERVER_EXIT")
        if time.monotonic()-started>180:failures=0
        failures+=1
        delay=min(30,2**min(5,failures-1))
        record_incident("reconnecting",reason,failures,delay)
        if not await pause(delay):return

async def manage(server,address):
    status("namespace")
    client=None
    for _ in range(60):
        if (STATE/"stop").exists():return
        if server.poll()!=None:raise RuntimeError("SERVER_EXIT")
        try:
            client=await Client.connect(address,namespace="dart")
            try:
                await client.workflow_service.register_namespace(RegisterNamespaceRequest(namespace="dart",
                    workflow_execution_retention_period=Duration(seconds=604800)),timeout=timedelta(seconds=4))
            except RPCError as e:
                if e.status!=RPCStatusCode.ALREADY_EXISTS:raise
            probe=await health_client(address)
            break
        except (TypeError, AttributeError) as exc:
            raise RuntimeError("TEMPORAL_SDK") from exc
        except (RuntimeError, RPCError, OSError) as exc:
            if _ == 59 or (isinstance(exc,RPCError) and exc.status not in TRANSIENT):
                raise RuntimeError("NAMESPACE") from exc
            await asyncio.sleep(1)
    queue="dart-windows-v1"
    running=set()
    misses=0
    async with Worker(client,task_queue=queue,workflows=[Deadline]):
        while not (STATE/"stop").exists():
            if server.poll()!=None:raise RuntimeError("SERVER_EXIT")
            problem=await health(probe)
            if problem:
                misses+=1
                delay=2**(misses-1) if misses<3 else 0
                record_incident("health_retry",problem,misses,delay)
                if misses>=3:raise RuntimeError("HEALTH_RECONNECT")
                if not await pause(delay):return
                continue
            if misses:
                record_incident("recovered","health SERVING",misses,0)
                misses=0
            errors=[]
            for key,b in load(PROJECTS,{}).items():
                if b.get("auto") and not b.get("paused"):
                    try:
                        await asyncio.to_thread(command,dict(action="route",id=key))
                        b=load(PROJECTS,{}).get(key,{})
                    except ValueError as e:
                        # A concurrent panel operation holds the lock. Retry at the next poll.
                        if str(e)!="BUSY":errors.append(type(e).__name__)
                        continue
                    except Exception as e:errors.append(type(e).__name__)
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
            for attempt in range(4):
                try:
                    with stack() as params:asyncio.run(supervise(*params))
                    break
                except RuntimeError as failure:
                    if str(failure)=="STOP_REQUESTED":break
                    if str(failure)!="SERVER_EXIT" or attempt==3:raise
                    delay=2**attempt
                    record_incident("reconnecting","SERVER_EXIT",attempt+1,delay)
                    if not asyncio.run(pause(delay)):break
            status("stopped")
        except Exception as e:
            cause=e.__cause__ or e
            detail=type(cause).__name__
            if isinstance(cause,RPCError):detail+=" "+cause.status.name
            if str(e)=="TEMPORAL_SDK":detail+=" Client.connect / register_namespace"
            status("failed",detail=detail,error=str(e) if re.fullmatch("[A-Z_]+",str(e)) else type(e).__name__)
            sys.exit(1)
