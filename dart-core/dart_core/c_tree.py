"""One launch per Windows Job. No uncontained fallback or breakaway."""
import ctypes as ct
from ctypes import wintypes as wt
import os
import subprocess
import threading
import time
import uuid


class _Limits(ct.Structure):
    _fields_ = [
        ("process_time", ct.c_int64), ("job_time", ct.c_int64),
        ("flags", wt.DWORD), ("min_ws", ct.c_size_t), ("max_ws", ct.c_size_t),
        ("process_limit", wt.DWORD), ("affinity", ct.c_size_t),
        ("priority", wt.DWORD), ("scheduling", wt.DWORD),
        ("io_counters", ct.c_uint64 * 6), ("memory", ct.c_size_t * 4),
    ]


class _Accounting(ct.Structure):
    _fields_ = [("times", ct.c_int64 * 4), ("faults", wt.DWORD),
                ("total", wt.DWORD), ("active", wt.DWORD), ("ended", wt.DWORD)]


class _Thread(ct.Structure):
    _fields_ = [(s, wt.DWORD) for s in
                ("size", "usage", "tid", "pid", "base", "delta", "flags")]


def _api():
    if os.name != "nt":
        raise OSError("Windows Job Objects required")
    api = ct.WinDLL("kernel32", use_last_error=True)
    h, d, p = wt.HANDLE, wt.DWORD, ct.c_void_p
    for name, result, args in [
        ("CreateJobObjectW", h, [p, wt.LPCWSTR]),
        ("SetInformationJobObject", wt.BOOL, [h, d, p, d]),
        ("QueryInformationJobObject", wt.BOOL, [h, d, p, d, p]),
        ("AssignProcessToJobObject", wt.BOOL, [h, h]),
        ("TerminateJobObject", wt.BOOL, [h, d]),
        ("CreateToolhelp32Snapshot", h, [d, d]),
        ("Thread32First", wt.BOOL, [h, p]), ("Thread32Next", wt.BOOL, [h, p]),
        ("OpenThread", h, [d, wt.BOOL, d]), ("ResumeThread", d, [h]),
        ("GetProcessIdOfThread", d, [h]), ("CloseHandle", wt.BOOL, [h]),
    ]:
        fn = getattr(api, name)
        fn.restype, fn.argtypes = result, args
    return api


def _check(value):
    if not value:
        raise ct.WinError(ct.get_last_error())
    return value


class ControlledTree:
    """Caller owns close(). A receipt proves local termination only."""

    def __init__(self):
        self._lock = threading.RLock()
        self._api = api = _api()
        self._job = _check(api.CreateJobObjectW(None, None))
        self._used = False
        self._receipt = None
        limits = _Limits()
        limits.flags = 0x2000  # JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
        try:
            _check(api.SetInformationJobObject(self._job, 9, ct.byref(limits), ct.sizeof(limits)))
        except BaseException:
            api.CloseHandle(self._job)
            raise

    def _resume(self, pid):
        # Popen closes the primary thread handle. Reopen only the suspended
        # process's own unique thread, before any user code has run.
        api = self._api
        snap = api.CreateToolhelp32Snapshot(4, 0)
        if snap == wt.HANDLE(-1).value:
            raise ct.WinError(ct.get_last_error())
        item = _Thread()
        item.size = ct.sizeof(item)
        try:
            ok = api.Thread32First(snap, ct.byref(item))
            while ok:
                if item.pid == pid:
                    thread = _check(api.OpenThread(0x0802, False, item.tid))
                    try:
                        if api.GetProcessIdOfThread(thread) != pid or api.ResumeThread(thread) != 1:
                            raise OSError("unexpected thread ownership or suspend count")
                        return
                    finally:
                        api.CloseHandle(thread)
                ok = api.Thread32Next(snap, ct.byref(item))
            raise OSError("suspended thread not found")
        finally:
            api.CloseHandle(snap)

    def launch(self, argv, **kwargs):
        with self._lock:
            if self._used or not self._job or self._receipt:
                raise RuntimeError("tree unavailable")
            self._used = True
            flags = kwargs.get("creationflags", 0)
            if flags & 0x01000000:
                raise ValueError("breakaway forbidden")
            kwargs["creationflags"] = flags | 4  # CREATE_SUSPENDED
            proc = subprocess.Popen(argv, **kwargs)
            try:
                _check(self._api.AssignProcessToJobObject(self._job, int(proc._handle)))
                self._resume(proc.pid)
            except BaseException:
                proc.kill()
                proc.wait(timeout=5)
                raise
            return proc

    def active(self):
        with self._lock:
            info = _Accounting()
            _check(self._api.QueryInformationJobObject(
                self._job, 1, ct.byref(info), ct.sizeof(info), None))
            return int(info.active)

    def stop(self):
        with self._lock:
            if self._receipt:
                return dict(self._receipt)
            self._used = True
            end = time.monotonic() + 5
            _check(self._api.TerminateJobObject(self._job, 1))
            while self.active():
                if time.monotonic() >= end:
                    return dict(stopped=False, active_processes=self.active(), receipt_id="")
                time.sleep(.01)
            self._receipt = dict(stopped=True, active_processes=0, receipt_id=uuid.uuid4().hex)
            return dict(self._receipt)

    def close(self):
        with self._lock:
            if self._job:
                _check(self._api.CloseHandle(self._job))
                self._job = None
