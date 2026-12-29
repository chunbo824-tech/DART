"""No model calls. The host supplies raw JSON via stdin, never as argv."""
import json, sys, time, os
from pathlib import Path

def receive():
    raw=sys.stdin.buffer.read(1048577)
    if len(raw)>1048576:return
    payload=json.loads(raw)
    if not isinstance(payload,dict):return
    cwd=payload.get("cwd")
    session=payload.get("session_id") or payload.get("thread_id")
    if not isinstance(cwd,str) or not Path(cwd).is_absolute() or not session:return
    if os.path.normcase(os.path.abspath(cwd))!=os.path.normcase(os.getcwd()):return
    home=Path(__file__).resolve().parents[2]
    file=home/"config"/"projects.json"
    if not file.exists():return
    for key,b in json.loads(file.read_bytes()).items():
        a=b.get("active")
        if b["readOnly"] or b.get("paused"):continue
        direct=a and session==a["session"] and time.time()<a["deadline"]
        if not direct and not b.get("inbox"):continue
        if Path(cwd)!=Path(b["root"]):continue
        from control import local,app_id,spath
        if app_id(local(cwd))!=b["rootId"] or app_id(local(b["database"],False))!=b["dbId"]:return
        from dart_core.codex_hooks import receive_hook
        receive_hook(spath(key,a["run"] if direct else b["inbox"]),raw)
        return

if __name__=="__main__":
    try:receive()
    except Exception: pass
