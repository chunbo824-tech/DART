"""Pure config planning. No trust changes or host writes."""
import json
import tomllib
from dataclasses import dataclass


def unique(pairs):
    value = dict(pairs)
    if len(value) != len(pairs):
        raise ValueError("duplicate JSON key")
    return value


def parse(raw):
    value = json.loads(raw, object_pairs_hook=unique, parse_constant=reject)
    if not isinstance(value, dict) or not isinstance(value.get("hooks", {}), dict):
        raise ValueError("invalid hooks document")
    for groups in value.get("hooks", {}).values():
        if not isinstance(groups, list):
            raise ValueError("invalid hook groups")
        for group in groups:
            if not isinstance(group, dict) or not isinstance(group.get("hooks"), list):
                raise ValueError("invalid matcher")
            if any(not isinstance(h, dict) for h in group["hooks"]):
                raise ValueError("invalid handler")
    return value


def reject(value):
    raise ValueError(value)


@dataclass(frozen=True)
class Preview:
    before: tuple[bytes, bytes]
    after: tuple[bytes, bytes]

    def check(self, current):
        if current != self.before:
            raise ValueError("config changed since preview")
        return self.after

    def rollback(self, current):
        if current != self.after:
            raise ValueError("user edits detected, preserve and reconcile")
        return self.before


def plan(hooks, config, generated, mcp, previous=None):
    document = parse(hooks)
    if set(document) - {"hooks"}:
        raise ValueError("unrecognized root keys, leave existing hooks unchanged")
    entries = parse(generated)["hooks"]
    current = tomllib.loads(config.decode("utf-8"))
    extra = tomllib.loads(mcp.decode("utf-8"))
    if set(extra) != {"mcp_servers"} or set(extra["mcp_servers"]) != {"dsh_bridge"}:
        raise ValueError("unexpected MCP settings")
    if previous is not None:
        if previous.after != (hooks, config):
            raise ValueError("managed state changed")
        if plan(*previous.before, generated, mcp).after != previous.after:
            raise ValueError("upgrade requires separate review")
        return previous
    if "dsh_bridge" in current.get("mcp_servers", {}):
        raise ValueError("unowned MCP registration")
    groups = document.setdefault("hooks", {})
    for event, added in entries.items():
        target = groups.setdefault(event, [])
        for group in target:
            for hook in group["hooks"]:
                commands = [str(hook.get(k,"")).casefold() for k in ("command","commandWindows")]
                if any("codex_hooks.py" in cmd for cmd in commands):
                    raise ValueError("unowned DART receiver")
        target.extend(added)
    merged = config + b"\n" + mcp + b"\n"
    current.setdefault("mcp_servers", {}).update(extra["mcp_servers"])
    if tomllib.loads(merged.decode("utf-8")) != current:
        raise ValueError("MCP merge conflict")
    out = json.dumps(document, ensure_ascii=False, indent=2, allow_nan=False).encode()
    return Preview((hooks, config), (out, merged))
