"""Conservative preflight for a PG data directory after Windows shutdown."""
import os
from pathlib import Path
import subprocess as sp


def check_postmaster(pg, db, run=sp.run):
    # Only PostgreSQL may reclaim a stale postmaster.pid. In particular a reused
    # PID, an unreadable PID file or a different data directory must fail closed.
    if db.is_symlink() or db.is_junction():
        raise ValueError("LINK")
    pidfile=db/"postmaster.pid"
    if not os.path.lexists(pidfile):
        return False
    if pidfile.is_symlink() or not pidfile.is_file() or pidfile.stat().st_nlink!=1:
        raise RuntimeError("PG_IDENTITY")
    rows=pidfile.read_text(encoding="utf8").splitlines()
    if len(rows)<4 or not rows[0].isdigit() or not 0<int(rows[0])<2**32:
        raise RuntimeError("PG_IDENTITY")
    if not Path(rows[1]).is_absolute() or not db.samefile(rows[1]):
        raise RuntimeError("PG_IDENTITY")
    # pg_ctl status returns 3 for an accessible cluster with no running server.
    result=run([pg/"pg_ctl.exe","status","-D",db],timeout=15,stdin=sp.DEVNULL,
               stdout=sp.DEVNULL,stderr=sp.DEVNULL,creationflags=sp.CREATE_NO_WINDOW)
    if result.returncode!=3:
        raise RuntimeError("PG_ALREADY_RUNNING" if result.returncode==0 else "PG_IDENTITY")
    import ctypes
    from ctypes import wintypes
    kernel=ctypes.WinDLL("kernel32",use_last_error=True)
    kernel.OpenProcess.restype=wintypes.HANDLE
    kernel.OpenProcess.argtypes=[wintypes.DWORD,wintypes.BOOL,wintypes.DWORD]
    kernel.CloseHandle.argtypes=[wintypes.HANDLE]
    h=kernel.OpenProcess(0x1000,False,int(rows[0]))
    if h:
        kernel.CloseHandle(h)
        raise RuntimeError("PG_ALREADY_RUNNING")
    if ctypes.get_last_error()!=87:  # ERROR_INVALID_PARAMETER, no such process
        raise RuntimeError("PG_IDENTITY")
    return True

