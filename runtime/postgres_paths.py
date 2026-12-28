"""Keep a local PostgreSQL tree reachable via ASCII for its entire lifetime."""
import ctypes
import os
import string
from contextlib import contextmanager
from pathlib import Path


@contextmanager
def postgres_root(directory):
    root = Path(directory).resolve(strict=True)
    if not root.is_dir() or not root.drive.endswith(":"):
        raise ValueError("Expected a local directory")
    if str(root).isascii():
        yield root
        return
    api = ctypes.WinDLL("kernel32", use_last_error=True)
    define = api.DefineDosDeviceW
    define.argtypes = [ctypes.c_ulong, ctypes.c_wchar_p, ctypes.c_wchar_p]
    query = api.QueryDosDeviceW
    query.argtypes = [ctypes.c_wchar_p, ctypes.c_wchar_p, ctypes.c_ulong]
    target = "\\??\\" + str(root)
    flags = 1 | 8  # raw NT path, no shell broadcast
    for letter in reversed(string.ascii_uppercase[3:]):
        name = letter + ":"
        buf = ctypes.create_unicode_buffer(32768)
        if query(name, buf, len(buf)) or ctypes.get_last_error() != 2:
            continue
        if not define(flags, name, target):
            raise ctypes.WinError(ctypes.get_last_error())
        try:
            alias = Path(name + "\\")
            if not os.path.samefile(alias, root):
                raise RuntimeError("PostgreSQL path identity mismatch")
            yield alias
        finally:
            # Exact match only, never remove another process's mapping.
            if not define(flags | 2 | 4, name, target):
                raise ctypes.WinError(ctypes.get_last_error())
        return
    raise RuntimeError("No free drive letter for PostgreSQL")
