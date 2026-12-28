"""Trusted host registry. Clients supply only a tool name, never argv or cwd."""
from pathlib import Path
import sqlite3
import subprocess
import time
from contextlib import closing, contextmanager

from .controlled_tool import (assert_controlled_tool_allowed, _isolated_directory,
                              _positive_seconds, _probe_environment)


@contextmanager
def launch_fence(runtime):
    """Hold only across a read-only authorization check and process creation."""
    store = runtime.store
    uri = Path(store.path).resolve(strict=True).as_uri() + "?mode=rw"
    with store._lock, closing(sqlite3.connect(uri, uri=True, timeout=1)) as fence:
        fence.execute("BEGIN IMMEDIATE")
        yield


class ToolBroker:
    def __init__(self, runtime, registration, directory, commands):
        self.runtime = runtime
        self.registration = dict(registration)
        self.directory = _isolated_directory(runtime, directory)
        self.commands = {}
        for name, argv in commands.items():
            if (not isinstance(name, str) or not name or not isinstance(argv, tuple)
                    or not argv or not all(isinstance(s, str) for s in argv)):
                raise ValueError("expected fixed command tuple")
            exe = Path(argv[0])
            if not exe.is_absolute() or not exe.is_file() or exe.suffix.lower() in {".bat", ".cmd"}:
                raise ValueError("absolute executable required")
            self.commands[name] = (str(exe.resolve(strict=True)), *argv[1:])

    def run(self, name, *, timeout=30):
        argv = self.commands[name]
        timeout = _positive_seconds(timeout, "timeout")
        check = lambda: assert_controlled_tool_allowed(self.runtime, self.registration)
        proc = None
        try:
            # Serialize admission and process creation with all ledger writers.
            # No child execution is awaited under the reservation.
            with launch_fence(self.runtime):
                directory = _isolated_directory(self.runtime, self.directory)
                check()
                proc = subprocess.Popen(argv, cwd=directory, env=_probe_environment(),
                                        stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                                        stderr=subprocess.DEVNULL, shell=False)
            deadline = time.monotonic() + timeout
            while proc.poll() is None:
                check()
                left = deadline - time.monotonic()
                if left <= 0:
                    raise subprocess.TimeoutExpired(name, timeout)
                try:
                    proc.wait(timeout=min(left, .1))
                except subprocess.TimeoutExpired:
                    pass
            check()
            if proc.returncode:
                raise subprocess.CalledProcessError(proc.returncode, name)
            return proc.returncode
        finally:
            if proc is not None and proc.poll() is None:
                proc.kill()
                proc.wait()
