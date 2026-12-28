"""Read-only reconciliation against an authenticated, isolated Codex host.

Only scan a dedicated project. A content match is evidence, never permission
to create another thread, start work or infer desktop visibility.
"""
from pathlib import Path


def reconcile_thread(rpc, *, project_id, cwd, background, expected_reply,
                     bound_thread=None, bound_turn=None, max_pages=10):
    unknown = {"status":"unknown", "retry_create":False, "desktop_visible":None}
    if not all(isinstance(x,str) and x.strip() for x in
               (project_id, background, expected_reply)):
        return unknown
    try:
        root = Path(cwd)
        if not root.is_absolute() or not root.is_dir():
            return unknown
        root = root.resolve(strict=True)
        params = dict(projectId=project_id, modelProviders=[], limit=50,
                      sourceKinds=["appServer","cli","exec","vscode","unknown"])
        seen, cursors, matches = set(), set(), []
        for _ in range(max_pages):
            page = rpc("thread/list", dict(params))
            if not isinstance(page["data"],list):
                return unknown
            for entry in page["data"]:
                tid = entry["id"]
                if not isinstance(tid,str) or not tid or tid in seen:
                    return unknown
                seen.add(tid)
                thread = rpc("thread/read",dict(threadId=tid,includeTurns=True))["thread"]
                if (thread["id"] != tid or thread["projectId"] != project_id
                        or thread.get("ephemeral") is not False):
                    return unknown
                for turn in thread["turns"]:
                    users = [i for i in turn["items"] if i["type"]=="userMessage"]
                    texts = [p.get("text") for i in users for p in i["content"]]
                    if background not in texts:
                        continue
                    replies = [i.get("text") for i in turn["items"] if i["type"]=="agentMessage"]
                    if (len(users)!=1 or texts!=[background] or replies!=[expected_reply]
                            or turn["status"]!="completed" or not isinstance(turn["id"],str)
                            or not turn["id"] or not Path(thread["cwd"]).is_absolute()
                            or Path(thread["cwd"]).resolve(strict=True)!=root):
                        return unknown
                    matches.append((tid,turn["id"]))
            cursor=page.get("nextCursor")
            if cursor is None:
                break
            if not isinstance(cursor,str) or not cursor or cursor in cursors:
                return unknown
            cursors.add(cursor)
            params["cursor"]=cursor
        else:
            return unknown
    except Exception:
        return unknown
    if not matches:
        return unknown
    if len(matches)!=1:
        return dict(unknown,status="conflict")
    thread_id,turn_id=matches[0]
    if ((bound_thread is not None and thread_id!=bound_thread) or
            (bound_turn is not None and turn_id!=bound_turn)):
        return dict(unknown,status="conflict")
    return dict(unknown,status="confirmed" if bound_thread and bound_turn else "candidate",
                thread_id=thread_id,turn_id=turn_id)
