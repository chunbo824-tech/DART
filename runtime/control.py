"""DART user-scope control operations. Input and output are UTF-8 JSON."""
import json, os, sys, time, uuid, tempfile, hashlib, msvcrt, contextlib, re
from pathlib import Path
from dart_core.store import Store
from dart_core.runtime import LocalRuntime
from dart_core.codex_hooks import write_hook_config, read_hook_spool
from dart_core.codex_events import ingest_observation
from dart_core.resume import resume_context
from dart_core.plan import validate_plan
from codex_config import parse
import manual_review

HERE=Path(__file__).resolve().parent
HOME=HERE.parents[1]
CONFIG=HOME/"config"
PROJECTS=CONFIG/"projects.json"
HOOK=CONFIG/"hook.json"
STATE=HOME/"state"

def load(p,default=None):
    if not p.exists(): return default
    return json.loads(p.read_text(encoding="utf-8-sig"))

def save(path,obj):
    atomic(path,json.dumps(obj,ensure_ascii=False,indent=2,allow_nan=False).encode("utf-8")+b"\n")

def atomic(path,data,expected=...):
    path.parent.mkdir(parents=True,exist_ok=True)
    fd,tmp=tempfile.mkstemp(dir=path.parent)
    try:
        with os.fdopen(fd,"wb") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        if expected is not ... and (path.read_bytes() if path.exists() else None)!=expected:
            raise ValueError("CONFIG_CHANGED")
        if path.is_symlink() or path.is_junction(): raise ValueError("LINK")
        os.replace(tmp,path)
    finally:
        Path(tmp).unlink(missing_ok=True)

@contextlib.contextmanager
def lock(name="control"):
    STATE.mkdir(exist_ok=True,parents=True)
    with open(STATE/(name+".lock"),"a+b") as f:
        f.seek(0)
        try: msvcrt.locking(f.fileno(),msvcrt.LK_NBLCK,1)
        except OSError: raise ValueError("BUSY")
        yield

def digest(data):
    return hashlib.sha256(data).hexdigest()

def local(text,folder=True):
    p=Path(text)
    if not p.is_absolute() or len(p.drive)!=2 or p==Path(p.anchor) or ':' in str(p)[2:]:
        raise ValueError("LOCAL_PATH_REQUIRED")
    if any(x.is_symlink() or x.is_junction() for x in [p,*p.parents]):
        raise ValueError("LINK")
    p=p.resolve(strict=True)
    if not (p.is_dir() if folder else p.is_file()): raise ValueError("INVALID_PATH")
    return p

def app_id(path):
    s=path.stat()
    return [s.st_dev,s.st_ino]

def project_state(b):
    path=local(b["database"],False)
    if app_id(path)!=b["dbId"] or app_id(local(b["root"]))!=b["rootId"]:
        raise ValueError("IDENTITY_CHANGED")
    with Store(path,read_only=True) as store:
        state=store.read_consistent_state()
        plans=state["tables"]["plans"]
        if {x["project_id"] for x in plans}!={b["projectId"]} or max(x["plan_version"] for x in plans)!=b["version"]:
            raise ValueError("PLAN_CHANGED")
        if not state["cache_matches_ledger"]: raise ValueError("CACHE_CONFLICT")
        return state

def bind(args,projects):
    root=local(args["root"])
    if root.is_relative_to(HOME) or HOME.is_relative_to(root) or root.is_relative_to(Path.home()/".codex") or root.is_relative_to(Path.home()/".dsh"): raise ValueError("PRIVATE_DIRECTORY")
    for b in projects.values():
        other=Path(b["root"])
        if other.is_relative_to(root) or root.is_relative_to(other):
            raise ValueError("OVERLAPPING_PROJECT")
    key=uuid.uuid4().hex
    directory=HOME/"data"/key
    external=bool(args.get("ledger"))
    if external:
        db=local(args["ledger"],False)
        if not db.is_relative_to(root) or db.suffix.lower() not in {".sqlite",".sqlite3",".db"}:
            raise ValueError("LEDGER_OUTSIDE_PROJECT")
        with Store(db,read_only=True) as s:
            st=s.read_consistent_state()
            plans=st["tables"]["plans"]
            if st["checkpoint_status"]!="valid" or not st["cache_matches_ledger"] or len({r["project_id"] for r in plans})!=1:
                raise ValueError("REVIEW_LEDGER")
            last=max(plans,key=lambda r:r["plan_version"])
            pid,ver=last["project_id"],last["plan_version"]
            if args.get("projectId")!=pid or str(ver)!=str(args.get("version")): raise ValueError("PLAN_ID_REQUIRED")
    else:
        src=root/"plan.v1.json"
        if src.exists() and args.get("auto") is True:raise ValueError("EXPLICIT_PLAN")
        if src.exists():
            src=local(src,False)
            if src.stat().st_size>4194304:raise ValueError("PLAN_TOO_LARGE")
            plan=load(src)
        else:
            plan=load(HERE/"example.json")
            plan["project_id"]="project-"+key[:12]
        plan=validate_plan(plan,root)
        pid,ver=plan["project_id"],plan["plan_version"]
        if ver!=1: raise ValueError("PLAN_VERSION")
        directory.mkdir(parents=True)
        db=directory/"ledger.sqlite"
        rt=LocalRuntime(db,root)
        try:
            rt.load_plan("initial-"+key,plan)
            rt.store.checkpoint()
        finally:rt.close()
    record=dict(root=str(root),rootId=app_id(root),database=str(db),dbId=app_id(db),
                projectId=pid,version=ver,readOnly=external,active=None)
    if not external and args.get("auto") is True:
        record.update(auto=True,inbox=uuid.uuid4().hex,sessions={})
        write_hook_config(spath(key,record["inbox"]),STATE/(record["inbox"]+".json"))
    project_state(record)
    projects[key]=record
    save(PROJECTS,projects)
    return dict(id=key,**record)

def spath(key,run):
    if not re.fullmatch('[a-f0-9]{32}',key) or not re.fullmatch('[a-f0-9]{32}',run):
        raise ValueError("INVALID_BINDING")
    return HOME/"spool"/key/run

def review_history(tables):
    decisions=[r for r in tables.get("runtime_meta",[]) if r.get("kind")==manual_review.REVIEW_KIND]
    history=[]
    for row in sorted(decisions,key=lambda r:r["recorded_at"],reverse=True)[:25]:
        results=[v for v in tables["verifications"] if v.get("candidate_id")==row["candidate_id"]
                 and v.get("task_id")==row["task_id"] and manual_review._reviewed_outcome(v,row["rule_id"])==row["decision"]]
        result=results[-1] if results else {}
        history.append(dict(task=row["task_id"],candidateId=row["candidate_id"],decision=row["decision"],
            reason=row["reason"],reviewer=row["reviewer"],verificationId=result.get("id"),
            verdict=result.get("verdict"),artifacts=row["artifacts"]))
    return history

def snapshot(key,b,task=None):
    state=project_state(b)
    running=b.get("active")
    return dict(id=key,**b,checkpoint=state["checkpoint_status"],cursor=state["cursor"],
        tasks=[dict(id=t["id"],status=t["status"],title=t["spec"].get("title",""),
                    timeout=t["spec"].get("timeout_seconds")) for t in state["tables"]["tasks"]],
        observations=sum(1 for _ in frames(key,b)) if running else 0,
        reviewHistory=review_history(state["tables"]),review=manual_review.pending_review(state,task))

def execution(b):
    if b["readOnly"]:raise ValueError("READ_ONLY")
    st=project_state(b)
    if st["checkpoint_status"]!="valid":raise ValueError("CHECKPOINT")
    rt=LocalRuntime(Path(b["database"]),Path(b["root"]))
    return rt

def release(rt):
    recovery=uuid.uuid4().hex
    rt.recover(recovery)
    rt.release_dispatch("open-"+recovery,authority="operator",recovery_key=recovery,
        evidence={"kind":"operator_release","recovery_key":recovery,"operator_id":"local-dsh-owner"})

def begin(key,b,args,projects):
    if b["active"] or b.get("paused"):raise ValueError("ACTIVE_ATTEMPT")
    session=args.get("session","").strip()
    if not re.fullmatch(r"[a-zA-Z0-9_.-]{1,128}",session):raise ValueError("CODEX_SESSION_REQUIRED")
    run=uuid.uuid4().hex
    rt=execution(b)
    try:
        task=rt.get("tasks",args["task"])
        if not task or task["status"]!="ready" or task["spec"].get("timeout_seconds")!=7200:
            raise ValueError("SELECT_READY_7200")
        if task["spec"].get("worker")!="manual": raise ValueError("WORKER_POLICY_REQUIRED")
        write_hook_config(spath(key,run),STATE/(run+".json"))
        release(rt)
        started=rt.start_worker(run,args["task"])
        b["active"]=dict(run=run,session=session,task=args["task"],attempt=started["attempt_id"],
                         generation=started["candidate_generation"],deadline=started["deadline"])
        if args.get("automatic"):
            b["sessions"][session].update(state="running",run=run)
        save(PROJECTS,projects)
        rt.store.checkpoint()
    finally:rt.close()
    return snapshot(key,b)

def route(key,b,projects):
    """Only local, opted-in template projects. No tools or automatic acceptance."""
    if not b.get("auto") or b.get("paused") or b["readOnly"]:return
    sessions=b["sessions"]
    from routing import observe
    changed=observe(sessions,read_hook_spool(spath(key,b["inbox"])))
    if changed:save(PROJECTS,projects)
    if b["active"]:return
    for sid,rec in sessions.items():
        if rec["state"]!="queued":continue
        state=project_state(b)
        tasks=state["tables"]["tasks"]
        ready=[t for t in tasks if t["status"]=="ready"]
        if not ready:
            if not all(t["status"]=="completed" for t in tasks):return
            plan=max(state["tables"]["plans"],key=lambda p:p["plan_version"])["plan"]
            plan["plan_version"]+=1
            task=load(HERE/"example.json")["tasks"][0]
            task["id"]="Review"+str(plan["plan_version"])
            plan["tasks"].append(task)
            rt=execution(b)
            try:
                rt.load_plan("extend-"+rec["first"],validate_plan(plan,Path(b["root"])))
                rt.store.checkpoint()
            finally:rt.close()
            b["version"]=plan["plan_version"]
            save(PROJECTS,projects)
        elif len(ready)==1:task=ready[0]
        else:return
        begin(key,b,dict(session=sid,task=task["id"],automatic=True),projects)
        return

def frames(key,b):
    active=b["active"]
    rec=b.get("sessions",{}).get(active["session"],{})
    if rec.get("run")==active["run"]:
        for oid,event in read_hook_spool(spath(key,b["inbox"])):
            if oid>=rec["first"] and (event.get("session_id") or event.get("thread_id"))==active["session"]:
                yield oid,event
    yield from read_hook_spool(spath(key,active["run"]))

def ingest(key,b):
    from types import SimpleNamespace
    active=b["active"]
    if not active or b["readOnly"]: return 0
    project_state(b)
    count=0
    with Store(b["database"]) as store:
        seen=STATE/"receipts"/active["run"]
        seen.mkdir(exist_ok=True,parents=True)
        for oid,event in frames(key,b):
            if (seen/oid).exists(): continue
            if event.get("session_id",event.get("thread_id"))!=active["session"]: continue
            ingest_observation(SimpleNamespace(store=store),task_id=active["task"],
                attempt_id=active["attempt"],candidate_generation=active["generation"],
                run_id=active["run"],source="codex-hook",observation_id=oid,event=event)
            (seen/oid).touch()
            count+=1
        if count: store.checkpoint()
    return count

def hooks_path():
    root=local(os.environ.get("CODEX_HOME") or (Path.home()/".codex"))
    path=root/"hooks.json"
    if path.is_symlink() or path.is_junction() or (path.exists() and path.stat().st_nlink!=1):
        raise ValueError("HOOK_PATH")
    return path

def desired_hooks():
    from dart_core.codex_hooks import HOOK_EVENTS
    from shlex import quote
    tokens=[str(Path(sys.executable)),"-B",str(HERE/"receiver.py")]
    win="& "+" ".join("'"+w.replace("'","''")+"'" for w in tokens)
    cmd=" ".join(quote(w) for w in tokens)
    return {event:{"matcher":".*","hooks":[dict(type="command",command=cmd,commandWindows=win,timeout=10)]} for event in HOOK_EVENTS}

def hook_action(mode,args):
    path=hooks_path()
    data=path.read_bytes() if path.exists() else None
    obj=parse(data if data is not None else b"{}")
    if set(obj)-{"hooks"}:raise ValueError("UNSUPPORTED_HOOKS")
    events=obj.setdefault("hooks",{})
    current=load(HOOK)
    if current and current["path"]!=str(path):raise ValueError("CODEX_HOME_CHANGED")
    want=desired_hooks()
    managed=current["entries"] if current else {}
    for name,entry in managed.items():
        if events.get(name,[]).count(entry)!=1:raise ValueError("USER_MODIFIED")
        events[name].remove(entry)
        if not events[name] and name not in current["originalEvents"]: del events[name]
    for groups in events.values():
        for group in groups:
            for h in group["hooks"]:
                if any(t in str(h).lower() for t in ("codex_hooks.py","receiver.py")):
                    raise ValueError("UNMANAGED_HOOK")
    token=digest((data if data is not None else b"absent")+str(path).encode()+json.dumps(want).encode())
    preview=dict(path=str(path),managed=bool(current),matches=managed==want,token=token,
                 events=list(want),existing=sum(len(x) for x in events.values()))
    if mode=="preview":return preview
    if args.get("token")!=token:raise ValueError("PREVIEW_REQUIRED")
    if mode=="remove" and not current:return preview
    if mode=="remove" and any(p.get("active") for p in load(PROJECTS,{}).values()):raise ValueError("BUSY")
    if mode=="enable" and managed==want:return preview
    backup=HOME/"backups"/(uuid.uuid4().hex+".json")
    if data is not None:atomic(backup,data)
    if mode=="enable":
        originals=list(events)
        for name,entry in want.items():events.setdefault(name,[]).append(entry)
        new=dict(path=str(path),entries=want,originalEvents=originals,backup=str(backup))
    else:new=None
    output=(json.dumps(obj,ensure_ascii=False,indent=2)+"\n").encode()
    txn=STATE/"pending-hook.json"
    save(txn,dict(path=str(path),before=digest(data or b""),after=digest(output),next=new))
    atomic(path,output,data)
    save(HOOK,new)
    txn.unlink()
    return hook_action("preview",{})

def repair_hook():
    txn=STATE/"pending-hook.json"
    pending=load(txn)
    if not pending:return
    path=hooks_path()
    if pending["path"]!=str(path): raise ValueError("CODEX_HOME_CHANGED")
    actual=digest(path.read_bytes() if path.exists() else b"")
    if actual==pending["after"]:save(HOOK,pending["next"])
    elif actual!=pending["before"]:raise ValueError("USER_MODIFIED")
    txn.unlink()

def command(args):
    action=args["action"]
    if action=="info":
        import temporalio
        return dict(version="0.1.4",python=sys.version.split()[0],sdk=temporalio.__version__)
    with lock():
        repair_hook()
        projects=load(PROJECTS,{})
        if action=="status":
            heartbeat=load(STATE/"heartbeat.json",{})
            return dict(projects=[dict(id=k,**v) for k,v in projects.items()],hook=bool(load(HOOK)),
                        service=dict(heartbeat,stale=time.time()-heartbeat.get("time",0)>=30) if heartbeat else {})
        if action in ("preview","enable","remove"):return hook_action(action,args)
        if action=="bind":return bind(args,projects)
        key=args.get("id")
        if key not in projects:raise ValueError("SELECT_PROJECT")
        b=projects[key]
        if action=="route":return route(key,b,projects)
        if action=="pause":
            if b["active"] or b["readOnly"]:raise ValueError("ACTIVE_ATTEMPT")
            b["paused"]=not b.get("paused")
            save(PROJECTS,projects)
            return snapshot(key,b)
        if action=="inspect":return snapshot(key,b,args.get("task"))
        if action=="begin":
            return begin(key,b,dict(session=args.get("session",""),task=args["task"]),projects)
        if action=="delete":
            if b["active"] or b["readOnly"] or args.get("name")!=b["projectId"]:
                raise ValueError("DELETE_REFUSED")
            project_state(b)
            db=local(b["database"],False)
            if db!=HOME/"data"/key/"ledger.sqlite":raise ValueError("DELETE_REFUSED")
            out=HOME/"backups"/key/(uuid.uuid4().hex+".sqlite")
            out.parent.mkdir(exist_ok=True,parents=True)
            with Store(db,read_only=True) as s:s.backup(out)
            if app_id(local(db,False))!=b["dbId"]:raise ValueError("IDENTITY_CHANGED")
            del projects[key]
            save(PROJECTS,projects)
            try:db.unlink()
            except OSError:
                projects[key]=b
                save(PROJECTS,projects)
                raise
            return dict(path=str(out))
        if action=="sync":return dict(added=ingest(key,b))
        if action=="detach":
            if b["active"]:raise ValueError("ACTIVE_ATTEMPT")
            del projects[key]
            save(PROJECTS,projects)
            return dict(detached=True)
        project_state(b)
        if action=="resume":
            with Store(b["database"],read_only=True) as s:
                text=resume_context(s,b["projectId"],task_id=args.get("task") or None)
            out=HOME/"handoffs"/key/(uuid.uuid4().hex+"-RESUME.txt")
            atomic(out,text.encode("utf-8"))
            return dict(path=str(out),sha256=digest(out.read_bytes()))
        if action=="backup":
            out=HOME/"backups"/key/(uuid.uuid4().hex+".sqlite")
            out.parent.mkdir(exist_ok=True,parents=True)
            with Store(b["database"],read_only=True) as s: seq,checksum=s.backup(out)
            return dict(path=str(out),seq=seq,digest=checksum)
        if action in ("candidate","expire"):
            a=b["active"]
            if not a:raise ValueError("NO_ATTEMPT")
            if args.get("run")!=a["run"]:raise ValueError("STALE_ATTEMPT")
            ingest(key,b)
            rt=execution(b)
            try:
                if action=="expire":
                    if time.time()<a["deadline"]:raise ValueError("NOT_DUE")
                    release(rt)
                    rt.run_due_timers("timer-"+a["run"])
                else:
                    if time.time()>=a["deadline"]:raise ValueError("EXPIRED")
                    artifacts=[]
                    for name in rt.get("tasks",a["task"])["spec"]["outputs"]:
                        file=local(Path(b["root"])/name,False)
                        if not file.is_relative_to(Path(b["root"])):raise ValueError("OUTPUT_PATH")
                        with file.open("rb") as f:sha=hashlib.file_digest(f,"sha256").hexdigest()
                        artifacts.append({"path":name,"sha256":sha})
                    if time.time()>=a["deadline"]:raise ValueError("EXPIRED")
                    rt.submit_candidate("submit-"+a["run"],a["attempt"],artifacts)
                rt.store.checkpoint()
                if rt.get("activity_attempts",a["attempt"])["status"]=="started":
                    raise ValueError("ATTEMPT_UNSETTLED")
                rec=b.get("sessions",{}).get(a["session"],{})
                if rec.get("run")==a["run"]:rec["state"]="closed"
                b["active"]=None
                save(PROJECTS,projects)
            finally:rt.close()
            return snapshot(key,b)
        if action=="review":
            return manual_review.review(sys.modules[__name__],key,b,args,projects)
        raise ValueError("UNKNOWN_ACTION")

if __name__=="__main__":
    try:
        result=command(json.load(sys.stdin.buffer))
        print(json.dumps({"result":result},ensure_ascii=True))
    except Exception as e:
        err=str(e)
        print(json.dumps({"error":err if re.fullmatch("[A-Z_0-9]{3,64}",err) else type(e).__name__}))
