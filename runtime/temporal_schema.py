"""Sequential Temporal 1.33 migrations with read-only PostgreSQL verification."""
import ctypes as ct
import json
import re
import time
from pathlib import Path


def versions(directory: Path) -> list[str]:
    result = []
    for folder in directory.iterdir():
        if not folder.is_dir():
            continue
        if (folder.is_symlink() or folder.is_junction() or
                not re.fullmatch(r"v[0-9]+\.[0-9]+(?:\.[0-9]+)?", folder.name)):
            raise RuntimeError("SCHEMA_MANIFEST")
        version = folder.name[1:]
        if json.loads((folder / "manifest.json").read_bytes()).get("CurrVersion") != version:
            raise RuntimeError("SCHEMA_MANIFEST")
        result.append(version)
    if not result or "0.0" in result:
        raise RuntimeError("SCHEMA_MANIFEST")
    return sorted(result, key=lambda value: tuple(map(int, value.split("."))))


def snapshot(pg, port, db, password):
    """Query the verified loopback server via the packaged libpq. No SQL writes."""
    if (db not in ("temporal", "temporal_visibility") or
            not re.fullmatch("[0-9]{1,5}", port) or not re.fullmatch("[0-9a-f]{64}", password)):
        raise ValueError("SCHEMA_CONNECTION")
    lib = ct.CDLL(str((pg / "libpq.dll").resolve(strict=True)))
    ptr, string, num = ct.c_void_p, ct.c_char_p, ct.c_int
    for name, ret, args in [
        ("PQconnectdb", ptr, [string]), ("PQstatus", num, [ptr]),
        ("PQexec", ptr, [ptr, string]), ("PQresultStatus", num, [ptr]),
        ("PQntuples", num, [ptr]), ("PQgetvalue", string, [ptr, num, num]),
        ("PQclear", None, [ptr]), ("PQfinish", None, [ptr]),
    ]:
        func = getattr(lib, name)
        func.restype, func.argtypes = ret, args
    conn = lib.PQconnectdb((
        f"hostaddr=127.0.0.1 port={port} user=temporal password={password} dbname={db} "
        "connect_timeout=5 sslmode=disable options='-c default_transaction_read_only=on "
        "-c statement_timeout=5000'"
    ).encode("ascii"))
    if not conn:
        raise RuntimeError("SCHEMA_CONNECTION")
    try:
        if lib.PQstatus(conn) != 0:
            raise RuntimeError("SCHEMA_CONNECTION")
        rows = lib.PQexec(conn, b"""
            SELECT v.curr_version, h.old_version, h.new_version
            FROM public.schema_version v LEFT JOIN public.schema_update_history h
              ON v.version_partition = h.version_partition
            WHERE v.version_partition = 0 AND v.db_name = current_database()
            ORDER BY h.update_time
        """)
        if not rows:
            raise RuntimeError("SCHEMA_QUERY")
        try:
            if lib.PQresultStatus(rows) != 2 or not 1 <= lib.PQntuples(rows) <= 1000:
                raise RuntimeError("SCHEMA_QUERY")
            entries = [tuple(lib.PQgetvalue(rows, row, col).decode("ascii") for col in range(3))
                       for row in range(lib.PQntuples(rows))]
        finally:
            lib.PQclear(rows)
    finally:
        lib.PQfinish(conn)
    return entries[0][0], [(old, new) for _, old, new in entries if new]


def migrate(directory, read, step, wait=time.sleep):
    # The upstream tool commits the version before writing its timestamp-keyed
    # history row. Never replay committed DDL or manufacture missing old rows.
    plan = ["0.0", *versions(directory)]
    current, history = read()
    if current not in plan:
        raise RuntimeError("SCHEMA_VERSION")
    start = plan.index(current)
    expected = dict(zip(plan[:start+1], ["0", *plan[:start]]))
    seen = set()
    for old, new in history:
        if new in seen or expected.get(new) != old:
            raise RuntimeError("SCHEMA_HISTORY")
        seen.add(new)
    gaps = [v for v in expected if v not in seen]
    for target in plan[start+1:]:
        # Each invocation performs exactly one update. Separate adjacent calls
        # across a Windows clock tick, even when the SQL is effectively a no-op.
        wait(.025)
        step(target)
        actual, rows = read()
        if actual != target or sorted(rows) != sorted([*history, (current, target)]):
            raise RuntimeError("SCHEMA_VERIFY")
        current, history = actual, rows
    return dict(previous=plan[start], current=current, applied=len(plan)-start-1,
                entries=len(history), preexistingGaps=gaps)
