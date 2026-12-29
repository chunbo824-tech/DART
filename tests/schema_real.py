"""Exercise a disposable Windows installation, including a post-commit crash."""
import json
import sys
from pathlib import Path
from unittest.mock import patch

import service as s

root = Path(sys.argv[1]).resolve()
assert root == s.HOME.resolve() and (root / "isolated.flag").is_file()
assert not s.PROJECTS.exists()
mode = sys.argv[2]
assert mode in ("fresh", "crash", "legacy")
db = root / "temporal"
assert not (db / "visibility-2.done").exists()
assert mode == "legacy" or not (db / "db").exists()
original = s.call
applied = []


def record(*args, **kwargs):
    original(*args, **kwargs)
    if "update" in args:
        assert args[-2] == "-v"
        applied.append((args[args.index("--db")+1], args[-1]))
        if mode == "crash" and len(applied) == 4:
            raise RuntimeError("TEST_CUT")


with s.lock("scheduler"), patch.object(s, "call", record):
    if mode == "crash":
        try:
            with s.stack():
                raise AssertionError("did not interrupt")
        except RuntimeError as e:
            assert str(e) == "TEST_CUT"
        assert not (db / "temporal-2.done").exists()
        assert not (db / "db/postmaster.pid").exists()
    with s.stack() as (server, _):
        assert server.poll() is None
        assert len(list(db.glob("*.done"))) == 6
        for name, count in (("temporal",20),("visibility",16)):
            if mode == "legacy" and name == "temporal":
                continue
            report = s.load(s.STATE / f"schema-{name}.json")
            print(mode, name, json.dumps(report),flush=True)
            assert report["current"] == f"1.{count-1}"
            if mode == "legacy":
                assert report["preexistingGaps"] and report["previous"] != "0.0"
                assert report["applied"] == len(applied)
            else:
                assert not report["preexistingGaps"] and report["entries"] == count+1
            if mode == "crash" and name == "temporal":
                assert report["previous"] == "1.3" and report["applied"] == 16
    s.status("stopped")
assert len(set(applied)) == len(applied)
assert not (db / "db/postmaster.pid").exists()
if mode != "legacy":
    assert len(applied) == 36
    assert "schema_update_history_pkey" not in (db / "pg.log").read_text(errors="replace")
print("PASS",mode,"applied",len(applied),"unique migrations; PG stopped")
