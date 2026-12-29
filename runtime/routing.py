"""Infer execution from one ordered stream of sanitized Codex observations."""
import re


def observe(sessions, stream):
    # The desktop can omit UserPromptSubmit on the actual project thread.
    # Never join the prompt from another thread or infer execution from a title request.
    starts = {}
    prompts = {}
    models = {}
    changed = False
    for oid, event in stream:
        sid = event.get("session_id") or event.get("thread_id")
        if (not isinstance(sid, str) or not re.fullmatch(r"[a-zA-Z0-9_.-]{1,128}", sid)
                or event.get("thread_id", sid) != sid or event.get("parent_agent_id")
                or event.get("parent_tool_use_id")):
            continue
        rec = sessions.get(sid)
        if rec and rec["state"] != "observing":
            continue
        turn = event.get("turn_id")
        kind = event["kind"]
        key = sid, turn
        if kind == "SessionStart":
            starts[sid] = oid
        elif kind == "UserPromptSubmit":
            prompts[key] = oid
            if not rec:
                sessions[sid] = dict(first=oid, state="observing")
                changed = True
        elif kind == "PreModelRequest" and turn and sid in starts and event.get("sampling_kind") == "sampling" and event.get("request_id"):
            models[key] = (event["request_id"], False)
        elif kind == "PostModelRequest" and key in models:
            request, _ = models[key]
            if event.get("request_id") == request:
                models[key] = (request, event.get("status") == "completed")
        elif kind == "Stop":
            prompts.pop(key, None)
            models.pop(key, None)
        elif kind == "PostToolUse":
            if key in prompts:
                source = "prompt"
            elif turn and event.get("tool_use_id") and models.get(key, (None, False))[1]:
                source = "desktop_turn"
            else:
                continue
            if not rec:
                rec = sessions[sid] = dict(first=starts[sid])
            rec.update(state="queued", trigger=oid, source=source, turn=turn)
            changed = True
    return changed

