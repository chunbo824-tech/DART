#!/usr/bin/env python3
"""Isolated Windows x64 Temporal development-server persistence probe (PK-A).

The probe starts its own operator-supplied Temporal CLI development server
(``temporal server start-dev``) on 127.0.0.1 with freshly allocated ports, a
fresh temporary directory, an explicit SQLite file and a dedicated namespace.
It creates an independent SDK test workflow, stops the server while that
workflow is waiting, restarts the server on the same store, looks the workflow
up by ID and completes it with a fresh Worker.

Safety properties:
* only processes spawned by this script are stopped, by their own Popen handle;
* no pre-existing Temporal server, DSH/Codex host, desktop, credential, project
  or business ledger is used or modified;
* the listening socket must be owned by the spawned child PID before the SDK
  connects (checked with the native Windows ``netstat`` command);
* stdout is one redacted JSON report without local paths, PIDs or hostnames.

This is a development-server feasibility probe. It is not production evidence.
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import importlib.metadata
import json
import math
import os
import platform
import re
import secrets
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any


SCHEMA = "dart-pka.temporal-probe.v1"
KIND = "isolated-temporal-dev-server-persistence-probe"
WORKFLOW_NAME = "pka.temporal.devserver.probe.v1"
ACTIVITY_NAME = "pka.temporal.devserver.probe.activity.v1"
RELEASE_VALUE = "resume"
LOOPBACK = "127.0.0.1"
PORT_NAMES = ("grpc", "http", "metrics", "ui")
_CREATE_NO_WINDOW = getattr(subprocess, "CREATE_NO_WINDOW", 0)

EXPECTED_CHECKS = (
    "windows_x64",
    "sdk_import",
    "temporal_cli_version",
    "server_start_1",
    "sqlite_file_created",
    "sdk_connect_1",
    "workflow_started",
    "workflow_waiting_before_restart",
    "server_stopped_1",
    "server_start_2_same_store",
    "sdk_connect_2",
    "workflow_found_by_id_after_restart",
    "history_preserved_after_restart",
    "workflow_completed_after_restart",
    "history_verified_final",
    "server_stopped_2",
    "temp_dir_removed",
)

LIMITATIONS = (
    "development server only: the CLI warns it is not intended for production "
    "and skips certain HTTP security checks",
    "single-node SQLite file store started by 'server start-dev'; no HA, "
    "replication, consistent backup/restore, upgrade or multi-user test",
    "no long-duration or wall-clock testing (for example 24h soak, 2h deadline, "
    "5h01 recovery, sleep/hibernate or clock change)",
    "no TLS/mTLS/authentication, service manager, login auto-start, health "
    "supervision or resource baseline",
    "no DART TaskWorkflow/TemporalBackend integration in this probe; only a "
    "standalone SDK probe workflow",
    "no real model, DSH, Codex, desktop/window, project, account or business "
    "ledger interaction",
    "native Windows x64 production deployment of Temporal Server is not "
    "established by this probe; standard-mode approval remains open",
    "version compatibility is observed only for the versions recorded above; "
    "other Temporal CLI/SDK/Python combinations are untested",
)

try:
    import temporalio
    from temporalio import activity, workflow
    from temporalio.api.enums.v1 import EventType
    from temporalio.api.workflowservice.v1 import GetSystemInfoRequest
    from temporalio.client import Client
    from temporalio.worker import Worker
except Exception as exc:  # pragma: no cover - reported as JSON by the probe
    temporalio = None  # type: ignore[assignment]
    _SDK_IMPORT_ERROR: BaseException | None = exc
else:
    _SDK_IMPORT_ERROR = None


if _SDK_IMPORT_ERROR is None:

    @activity.defn(name=ACTIVITY_NAME)
    async def _probe_activity(phase: str, label: str) -> str:
        return f"{phase}:{label}"

    @workflow.defn(name=WORKFLOW_NAME)
    class ProbeWorkflow:
        def __init__(self) -> None:
            self._stage = "created"
            self._released = False
            self._release_value: str | None = None

        @workflow.signal
        def release(self, value: str) -> None:
            if not self._released:
                self._released = True
                self._release_value = value

        @workflow.query
        def status(self) -> dict:
            return {"stage": self._stage, "released": self._released}

        @workflow.run
        async def run(self, label: str) -> dict:
            self._stage = "first-activity"
            first = await workflow.execute_activity(
                _probe_activity,
                args=["before", label],
                start_to_close_timeout=timedelta(seconds=15),
                schedule_to_close_timeout=timedelta(seconds=20),
            )
            self._stage = "waiting-for-release"
            await workflow.wait_condition(lambda: self._released)
            self._stage = "second-activity"
            second = await workflow.execute_activity(
                _probe_activity,
                args=[self._release_value, label],
                start_to_close_timeout=timedelta(seconds=15),
                schedule_to_close_timeout=timedelta(seconds=20),
            )
            self._stage = "completed"
            return {
                "label": label,
                "first": first,
                "second": second,
                "release": self._release_value,
            }

    _EVENT_FIELDS = (
        ("workflow_started", EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED),
        ("activity_completed", EventType.EVENT_TYPE_ACTIVITY_TASK_COMPLETED),
        ("workflow_signaled", EventType.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED),
        ("workflow_completed", EventType.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED),
    )


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace(
        "+00:00", "Z"
    )


def _sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _status_name(status: Any) -> str:
    return str(getattr(status, "name", status)).upper()


def _find_free_ports() -> dict[str, int]:
    held: list[socket.socket] = []
    ports: dict[str, int] = {}
    try:
        for name in PORT_NAMES:
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.bind((LOOPBACK, 0))
            held.append(sock)
            ports[name] = int(sock.getsockname()[1])
    finally:
        for sock in held:
            sock.close()
    return ports


def _port_open(port: int, timeout: float = 0.25) -> bool:
    try:
        with socket.create_connection((LOOPBACK, port), timeout=timeout):
            return True
    except OSError:
        return False


def _wait_port_closed(port: int, timeout: float = 5.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if not _port_open(port):
            return True
        time.sleep(0.1)
    return not _port_open(port)


def _base_env() -> dict[str, str]:
    env: dict[str, str] = {}
    for key in ("SYSTEMROOT", "WINDIR", "COMSPEC", "PATHEXT", "SYSTEMDRIVE"):
        value = os.environ.get(key)
        if value:
            env[key] = value
    root = env.get("SYSTEMROOT") or env.get("WINDIR")
    if root:
        env["PATH"] = os.pathsep.join((str(Path(root) / "System32"), root))
    return env


def _server_env(root: Path) -> dict[str, str]:
    env = _base_env()
    profile = root / "profile"
    paths = {
        name: profile / name for name in ("home", "appdata", "localappdata", "temp")
    }
    for path in paths.values():
        path.mkdir(parents=True, exist_ok=True)
    env.update(
        {
            "HOME": str(paths["home"]),
            "USERPROFILE": str(paths["home"]),
            "APPDATA": str(paths["appdata"]),
            "LOCALAPPDATA": str(paths["localappdata"]),
            "TEMP": str(paths["temp"]),
            "TMP": str(paths["temp"]),
        }
    )
    return env


def _listening_pids(port: int) -> set[int]:
    """Return PIDs owning TCP listening sockets on ``port`` (locale-independent)."""
    env = _base_env()
    netstat = shutil.which("netstat", path=env.get("PATH"))
    if not netstat:
        root = env.get("SYSTEMROOT") or env.get("WINDIR")
        candidate = Path(root) / "System32" / "netstat.exe" if root else None
        if candidate is not None and candidate.is_file():
            netstat = str(candidate)
    if not netstat:
        raise RuntimeError("netstat is unavailable for listening-port ownership check")
    completed = subprocess.run(
        [netstat, "-ano"],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        timeout=15,
        env=env,
        creationflags=_CREATE_NO_WINDOW,
    )
    if completed.returncode != 0:
        raise RuntimeError(f"netstat exited with code {completed.returncode}")
    text = completed.stdout.decode("utf-8", "replace")
    owners: set[int] = set()
    for line in text.splitlines():
        parts = line.split()
        if len(parts) < 5 or parts[0].upper() != "TCP":
            continue
        local, foreign, pid_text = parts[1], parts[2], parts[-1]
        if ":" not in local or not foreign.endswith(":0"):
            continue
        try:
            local_port = int(local.rsplit(":", 1)[1])
        except ValueError:
            continue
        if local_port == port and pid_text.isdigit():
            owners.add(int(pid_text))
    return owners


class _Server:
    def __init__(
        self,
        proc: subprocess.Popen,
        ports: dict[str, int],
        log_path: Path,
        log_fh: Any,
    ) -> None:
        self.proc = proc
        self.ports = ports
        self.log_path = log_path
        self._log_fh = log_fh

    def log_tail(self, limit: int = 3000) -> str:
        try:
            with open(self.log_path, "rb") as fh:
                fh.seek(0, os.SEEK_END)
                size = fh.tell()
                fh.seek(max(0, size - limit))
                data = fh.read()
            return data.decode("utf-8", "replace")
        except OSError:
            return ""

    def stop(self, timeout: float) -> dict[str, Any]:
        already_exited = self.proc.poll() is not None
        if not already_exited:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=timeout)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=timeout)
        self._close_log()
        return {"already_exited": already_exited, "exit_code": self.proc.returncode}

    def _close_log(self) -> None:
        if self._log_fh is not None:
            try:
                self._log_fh.close()
            finally:
                self._log_fh = None


def _spawn_server(
    executable: str,
    root: Path,
    ports: dict[str, int],
    namespace: str,
    db_path: Path,
    log_path: Path,
) -> _Server:
    command = [
        executable,
        "server",
        "start-dev",
        "--ip",
        LOOPBACK,
        "--ui-ip",
        LOOPBACK,
        "--port",
        str(ports["grpc"]),
        "--http-port",
        str(ports["http"]),
        "--metrics-port",
        str(ports["metrics"]),
        "--ui-port",
        str(ports["ui"]),
        "--headless",
        "--ui-disable-news-fetch",
        "--db-filename",
        str(db_path),
        "--namespace",
        namespace,
    ]
    log_fh = open(log_path, "wb")
    try:
        proc = subprocess.Popen(
            command,
            cwd=str(root),
            env=_server_env(root),
            stdin=subprocess.DEVNULL,
            stdout=log_fh,
            stderr=subprocess.STDOUT,
            creationflags=_CREATE_NO_WINDOW,
        )
    except BaseException:
        log_fh.close()
        raise
    return _Server(proc, ports, log_path, log_fh)


class ProbeFailure(Exception):
    pass


class Runner:
    _WINDOWS_PATH = re.compile(
        r"(?i)(?:[A-Z]:[\\/][^\s\"'<>|]*|\\\\[^\s\"'<>|]+)"
    )
    _ANSI = re.compile(r"\x1b\[[0-9;]*[A-Za-z]")

    def __init__(self, args: argparse.Namespace, report: dict[str, Any]) -> None:
        self.args = args
        self.report = report
        self.sensitive: list[str] = []
        self.failure: dict[str, str] | None = None
        self.server: _Server | None = None
        self.temp_root: Path | None = None
        self.executable = ""
        self.ports: dict[str, int] = {}
        self.namespace = ""
        self.task_queue = ""
        self.workflow_id = ""
        self.label = ""
        self.address = ""
        self.db_path: Path | None = None
        self.first_run_id = ""

    def _redact(self, value: Any) -> str:
        text = str(value)
        for token in sorted(
            (item for item in self.sensitive if item), key=len, reverse=True
        ):
            text = text.replace(token, "<redacted>")
            escaped = token.replace("\\", "\\\\")
            if escaped != token:
                text = text.replace(escaped, "<redacted>")
        text = self._WINDOWS_PATH.sub("<path>", text)
        text = self._ANSI.sub("", text)
        return text[:2000]

    def _check(
        self, name: str, passed: bool = True, detail: dict[str, Any] | None = None
    ) -> None:
        self.report["checks"].append(
            {"name": name, "passed": bool(passed), "detail": detail or {}}
        )

    def _has_check(self, name: str) -> bool:
        return any(item["name"] == name for item in self.report["checks"])

    def _fail(
        self, name: str, message: str, detail: dict[str, Any] | None = None
    ) -> None:
        error = self._redact(message)
        self.report["checks"].append(
            {
                "name": name,
                "passed": False,
                "detail": detail or {},
                "error": error,
            }
        )
        if self.failure is None:
            self.failure = {"stage": name, "error": error}
        raise ProbeFailure(error)

    def unexpected(self, stage: str, exc: BaseException) -> None:
        error = self._redact(f"{type(exc).__name__}: {exc}")
        self.report["checks"].append(
            {
                "name": f"{stage}_unexpected_error",
                "passed": False,
                "detail": {},
                "error": error,
            }
        )
        if self.failure is None:
            self.failure = {"stage": stage, "error": error}

    def _stage_platform(self) -> None:
        system = platform.system()
        machine = platform.machine()
        self.report["platform"] = {
            "system": system,
            "release": platform.release(),
            "version": platform.version(),
            "machine": machine,
        }
        if system != "Windows" or machine.lower() not in ("amd64", "x86_64"):
            self._fail("windows_x64", "probe requires native Windows x64")
        self._check("windows_x64", True, {"system": system, "machine": machine})

    def _stage_sdk(self) -> None:
        self.report["components"]["python"] = {
            "version": platform.python_version(),
            "implementation": platform.python_implementation(),
        }
        if _SDK_IMPORT_ERROR is not None:
            self._fail(
                "sdk_import",
                f"temporalio import failed: {type(_SDK_IMPORT_ERROR).__name__}: "
                f"{_SDK_IMPORT_ERROR}",
            )
        try:
            version = importlib.metadata.version("temporalio")
        except importlib.metadata.PackageNotFoundError:
            version = str(getattr(temporalio, "__version__", "unknown"))
        self.report["components"]["temporal_sdk"] = {
            "name": "temporalio",
            "version": version,
        }
        self._check("sdk_import", True, {"package": "temporalio", "version": version})

    def _stage_cli(self) -> None:
        supplied = self.args.temporal_bin or os.environ.get("DART_TEMPORAL_BIN")
        if supplied:
            candidate = Path(supplied).expanduser()
            if not candidate.is_file():
                self._fail(
                    "temporal_cli_version",
                    "supplied Temporal CLI executable does not exist or is not a file",
                )
            executable = str(candidate.resolve())
        else:
            executable = shutil.which("temporal") or ""
            if not executable:
                self._fail(
                    "temporal_cli_version",
                    "no Temporal CLI executable supplied; use --temporal-bin or "
                    "DART_TEMPORAL_BIN",
                )
        self.executable = executable
        self.sensitive.extend(
            [
                executable,
                str(Path(executable).resolve()),
                str(Path.home()),
                sys.executable,
            ]
        )
        try:
            completed = subprocess.run(
                [executable, "--version"],
                env=_base_env(),
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                timeout=min(30.0, self.args.operation_timeout),
                creationflags=_CREATE_NO_WINDOW,
            )
        except Exception as exc:
            self._fail(
                "temporal_cli_version",
                f"could not run Temporal CLI --version: {type(exc).__name__}: {exc}",
            )
        output = completed.stdout.decode("utf-8", "replace").strip()
        first_line = output.splitlines()[0].strip() if output else ""
        if completed.returncode != 0 or not first_line:
            self._fail(
                "temporal_cli_version",
                f"Temporal CLI --version failed (exit {completed.returncode}): "
                f"{output[-500:]}",
            )
        match = re.search(
            r"temporal version\s+(\S+)\s+\(Server\s+([^,)]+)(?:,\s*UI\s+([^)]+))?\)",
            first_line,
        )
        digest = hashlib.sha256()
        size = 0
        try:
            with open(executable, "rb") as fh:
                while True:
                    chunk = fh.read(1024 * 1024)
                    if not chunk:
                        break
                    digest.update(chunk)
                    size += len(chunk)
        except OSError as exc:
            self._fail(
                "temporal_cli_version",
                f"could not read Temporal CLI for identity digest: "
                f"{type(exc).__name__}: {exc}",
            )
        self.report["components"]["temporal_cli"] = {
            "version_line": first_line[:200],
            "cli_version": match.group(1) if match else None,
            "server_version": match.group(2).strip() if match else None,
            "ui_version": match.group(3).strip() if match and match.group(3) else None,
            "sha256": digest.hexdigest(),
            "size_bytes": size,
        }
        self._check(
            "temporal_cli_version", True, {"version_line": first_line[:120]}
        )

    def _stage_prepare(self) -> None:
        self.temp_root = Path(tempfile.mkdtemp(prefix="dart-pka-temporal-"))
        self.sensitive.extend([str(self.temp_root), str(self.temp_root.resolve())])
        self.ports = _find_free_ports()
        self.address = f"{LOOPBACK}:{self.ports['grpc']}"
        self.namespace = "pka-" + secrets.token_hex(8)
        self.task_queue = "pka-probe-" + secrets.token_hex(8)
        self.workflow_id = "pka-probe-wf-" + secrets.token_hex(8)
        self.label = "probe-" + secrets.token_hex(6)
        self.db_path = self.temp_root / "temporal-state.db"
        self.sensitive.extend(
            [self.namespace, self.task_queue, self.workflow_id, self.label]
        )
        self.report["isolation"] = {
            "bind_host": LOOPBACK,
            "loopback_only": True,
            "random_ephemeral_ports": True,
            "ports": "fresh per run for gRPC, HTTP API, metrics and UI",
            "state_store": "SQLite file inside the probe-owned temp directory",
            "namespace": "dedicated per run",
            "workflow_id": "random per run",
            "server_environment": "minimal allowlist; user profile redirected to temp",
            "listener_ownership_verified_before_connect": True,
            "process_control": "own Popen handle only; never kills by image name or port",
            "models_dsh_codex_desktop_ledger": "not invoked or modified",
        }

    def _stage_start_server(self, check_name: str, label: str) -> None:
        if self.temp_root is None or self.db_path is None:
            raise RuntimeError("probe temp directory is not initialised")
        log_path = self.temp_root / f"server-{label}.log"
        try:
            handle = _spawn_server(
                self.executable,
                self.temp_root,
                self.ports,
                self.namespace,
                self.db_path,
                log_path,
            )
        except Exception as exc:
            self._fail(
                check_name,
                f"failed to spawn owned Temporal dev server: {type(exc).__name__}: "
                f"{exc}",
            )
        self.server = handle
        deadline = time.monotonic() + self.args.startup_timeout
        while True:
            code = handle.proc.poll()
            if code is not None:
                self._fail(
                    check_name,
                    f"owned Temporal dev server exited before listening "
                    f"(exit {code}): {handle.log_tail()}",
                )
            if _port_open(self.ports["grpc"]):
                break
            if time.monotonic() >= deadline:
                self._fail(
                    check_name,
                    f"owned Temporal dev server did not listen within "
                    f"{self.args.startup_timeout:g}s: {handle.log_tail()}",
                )
            time.sleep(0.1)
        try:
            owners = _listening_pids(self.ports["grpc"])
        except Exception as exc:
            self._fail(
                check_name,
                f"cannot verify gRPC listener ownership before connecting: "
                f"{type(exc).__name__}: {exc}",
                {"exclusive_child_owner": False},
            )
        if owners != {handle.proc.pid}:
            self._fail(
                check_name,
                "gRPC listener is not exclusively the spawned child; refusing to "
                "connect",
                {"exclusive_child_owner": False},
            )
        self._check(
            check_name,
            True,
            {
                "owned_child": True,
                "bind_host": LOOPBACK,
                "start_command": "server start-dev",
                "sqlite_db_filename": True,
                "dedicated_namespace": True,
                "exclusive_child_owner": True,
            },
        )

    def _stop_server(self, check_name: str) -> None:
        server = self.server
        if server is None:
            self._fail(check_name, "no owned server handle to stop")
        try:
            stopped = server.stop(self.args.shutdown_timeout)
        except Exception as exc:
            self._fail(
                check_name,
                f"failed to stop owned server: {type(exc).__name__}: {exc}",
            )
        self.server = None
        closed = {
            name: _wait_port_closed(port, 5.0) for name, port in server.ports.items()
        }
        detail = {
            "owned_child_stopped": True,
            "already_exited": bool(stopped["already_exited"]),
            "exit_code": stopped["exit_code"],
            "ports_closed": closed,
        }
        if not all(closed.values()):
            self._fail(
                check_name,
                "owned server ports still accept connections after stop",
                detail,
            )
        self._check(check_name, True, detail)

    async def _connect(self, check_name: str) -> Any:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + self.args.operation_timeout
        attempt_timeout = max(1.0, min(15.0, self.args.operation_timeout))
        connect_timeout = max(1.0, min(5.0, self.args.operation_timeout))
        while True:
            try:
                client = await asyncio.wait_for(
                    Client.connect(
                        self.address,
                        namespace=self.namespace,
                        identity="pka-probe-client",
                        connect_timeout=timedelta(seconds=connect_timeout),
                    ),
                    timeout=attempt_timeout,
                )
                info = await asyncio.wait_for(
                    client.workflow_service.get_system_info(GetSystemInfoRequest()),
                    timeout=min(10.0, attempt_timeout),
                )
                self._check(
                    check_name,
                    True,
                    {
                        "server_version": str(
                            getattr(info, "server_version", "") or ""
                        )[:80],
                        "namespace": "dedicated",
                        "identity": "explicit",
                    },
                )
                return client
            except Exception as exc:
                if loop.time() >= deadline:
                    self._fail(
                        check_name,
                        f"SDK connection/readiness failed: {type(exc).__name__}: {exc}",
                    )
                await asyncio.sleep(0.25)

    async def _wait_waiting(self, handle: Any) -> dict[str, Any]:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + self.args.operation_timeout
        last_error = ""
        while loop.time() < deadline:
            try:
                state = await asyncio.wait_for(
                    handle.query("status"),
                    timeout=min(5.0, max(1.0, deadline - loop.time())),
                )
                if (
                    isinstance(state, dict)
                    and state.get("stage") == "waiting-for-release"
                ):
                    return state
            except Exception as exc:
                last_error = type(exc).__name__
            await asyncio.sleep(0.1)
        raise TimeoutError(
            "workflow did not reach waiting-for-release "
            f"(last query error: {last_error or 'none'})"
        )

    @staticmethod
    def _history_counts(history: Any) -> dict[str, int]:
        counts = {name: 0 for name, _ in _EVENT_FIELDS}
        for event in history.events:
            for name, event_type in _EVENT_FIELDS:
                if event.event_type == event_type:
                    counts[name] += 1
        return counts

    async def _phase_first(self) -> None:
        self._stage_start_server("server_start_1", "first")
        if self.db_path is None or self.temp_root is None:
            raise RuntimeError("probe temp directory is not initialised")
        deadline = time.monotonic() + min(10.0, self.args.startup_timeout)
        while not self.db_path.is_file() and time.monotonic() < deadline:
            time.sleep(0.1)
        if not self.db_path.is_file():
            self._fail(
                "sqlite_file_created",
                "start-dev --db-filename did not create the SQLite file",
            )
        self._check(
            "sqlite_file_created",
            True,
            {
                "regular_file": True,
                "size_bytes": self.db_path.stat().st_size,
            },
        )
        client = await self._connect("sdk_connect_1")
        async with Worker(
            client,
            task_queue=self.task_queue,
            workflows=[ProbeWorkflow],
            activities=[_probe_activity],
            identity="pka-probe-worker",
        ):
            try:
                handle = await asyncio.wait_for(
                    client.start_workflow(
                        ProbeWorkflow.run,
                        self.label,
                        id=self.workflow_id,
                        task_queue=self.task_queue,
                        execution_timeout=timedelta(
                            seconds=max(300.0, self.args.operation_timeout * 4)
                        ),
                    ),
                    timeout=self.args.operation_timeout,
                )
            except Exception as exc:
                self._fail(
                    "workflow_started",
                    f"workflow start failed: {type(exc).__name__}: {exc}",
                )
            self._check(
                "workflow_started",
                True,
                {
                    "workflow_type": WORKFLOW_NAME,
                    "workflow_id_sha256": _sha256_text(self.workflow_id),
                    "dedicated_namespace": True,
                    "dedicated_task_queue": True,
                },
            )
            try:
                await self._wait_waiting(handle)
                described = await asyncio.wait_for(
                    handle.describe(), timeout=self.args.operation_timeout
                )
                counts = self._history_counts(
                    await asyncio.wait_for(
                        handle.fetch_history(), timeout=self.args.operation_timeout
                    )
                )
            except Exception as exc:
                self._fail(
                    "workflow_waiting_before_restart",
                    f"workflow did not reach the durable wait: "
                    f"{type(exc).__name__}: {exc}",
                )
            expected = {
                "workflow_started": 1,
                "activity_completed": 1,
                "workflow_signaled": 0,
                "workflow_completed": 0,
            }
            if counts != expected:
                self._fail(
                    "workflow_waiting_before_restart",
                    "unexpected workflow history before restart",
                    {"history": counts},
                )
            status = _status_name(described.status)
            if "RUNNING" not in status:
                self._fail(
                    "workflow_waiting_before_restart",
                    "workflow status is not RUNNING before restart",
                    {"status": status},
                )
            self.first_run_id = described.run_id
            self._check(
                "workflow_waiting_before_restart",
                True,
                {
                    "stage": "waiting-for-release",
                    "history": counts,
                    "status": status,
                },
            )
        self._stop_server("server_stopped_1")

    async def _phase_second(self) -> None:
        self._stage_start_server("server_start_2_same_store", "second")
        client = await self._connect("sdk_connect_2")
        handle = client.get_workflow_handle(self.workflow_id)
        try:
            described = await asyncio.wait_for(
                handle.describe(), timeout=self.args.operation_timeout
            )
            counts = self._history_counts(
                await asyncio.wait_for(
                    handle.fetch_history(), timeout=self.args.operation_timeout
                )
            )
        except Exception as exc:
            self._fail(
                "workflow_found_by_id_after_restart",
                f"lookup by workflow ID failed after restart: "
                f"{type(exc).__name__}: {exc}",
            )
        same_run = bool(self.first_run_id) and described.run_id == self.first_run_id
        status = _status_name(described.status)
        if not (
            same_run
            and "RUNNING" in status
            and described.workflow_type == WORKFLOW_NAME
        ):
            self._fail(
                "workflow_found_by_id_after_restart",
                "workflow lookup returned an unexpected identity or status",
                {
                    "same_run_id": same_run,
                    "status": status,
                    "workflow_type": described.workflow_type,
                },
            )
        self._check(
            "workflow_found_by_id_after_restart",
            True,
            {
                "same_run_id": same_run,
                "status": status,
                "workflow_type": described.workflow_type,
                "workflow_id_sha256": _sha256_text(self.workflow_id),
            },
        )
        expected_history = {
            "workflow_started": 1,
            "activity_completed": 1,
            "workflow_signaled": 0,
            "workflow_completed": 0,
        }
        if counts != expected_history:
            self._fail(
                "history_preserved_after_restart",
                "workflow history differs after restart",
                {"history": counts},
            )
        self._check(
            "history_preserved_after_restart", True, {"history": counts}
        )

        expected_result = {
            "label": self.label,
            "first": f"before:{self.label}",
            "second": f"{RELEASE_VALUE}:{self.label}",
            "release": RELEASE_VALUE,
        }
        async with Worker(
            client,
            task_queue=self.task_queue,
            workflows=[ProbeWorkflow],
            activities=[_probe_activity],
            identity="pka-probe-worker",
        ):
            try:
                state = await self._wait_waiting(handle)
                if state.get("released"):
                    raise RuntimeError("replayed workflow state unexpectedly released")
                await asyncio.wait_for(
                    handle.signal("release", RELEASE_VALUE),
                    timeout=self.args.operation_timeout,
                )
                result = await asyncio.wait_for(
                    handle.result(), timeout=self.args.operation_timeout
                )
            except Exception as exc:
                self._fail(
                    "workflow_completed_after_restart",
                    f"post-restart continuation failed: "
                    f"{type(exc).__name__}: {exc}",
                )
            if result != expected_result:
                self._fail(
                    "workflow_completed_after_restart",
                    "workflow result did not match the probe contract",
                    {"result_verified": False},
                )
            self._check(
                "workflow_completed_after_restart",
                True,
                {
                    "result_verified": True,
                    "continued_after_restart": True,
                    "replayed_stage": "waiting-for-release",
                    "signal": "release",
                },
            )
            try:
                final_desc = await asyncio.wait_for(
                    handle.describe(), timeout=self.args.operation_timeout
                )
                final_counts = self._history_counts(
                    await asyncio.wait_for(
                        handle.fetch_history(), timeout=self.args.operation_timeout
                    )
                )
            except Exception as exc:
                self._fail(
                    "history_verified_final",
                    f"final history read failed: {type(exc).__name__}: {exc}",
                )
        final_status = _status_name(final_desc.status)
        expected_final = {
            "workflow_started": 1,
            "activity_completed": 2,
            "workflow_signaled": 1,
            "workflow_completed": 1,
        }
        history_ok = final_counts == expected_final
        identity_ok = (
            final_desc.run_id == self.first_run_id
            and final_desc.workflow_type == WORKFLOW_NAME
        )
        if not (history_ok and identity_ok and "COMPLETED" in final_status):
            self._fail(
                "history_verified_final",
                "final history/identity verification failed",
                {
                    "history": final_counts,
                    "history_matches": history_ok,
                    "same_run_id": final_desc.run_id == self.first_run_id,
                    "status": final_status,
                },
            )
        self._check(
            "history_verified_final",
            True,
            {
                "history": final_counts,
                "same_run_id": True,
                "status": final_status,
                "single_workflow_execution": True,
            },
        )
        self._stop_server("server_stopped_2")

    async def run(self) -> None:
        try:
            try:
                self._stage_platform()
                self._stage_sdk()
                self._stage_cli()
                self._stage_prepare()
                await self._phase_first()
                await self._phase_second()
            except ProbeFailure:
                raise
            except Exception as exc:
                self.unexpected("probe", exc)
                raise ProbeFailure("unexpected probe error") from exc
        finally:
            self._cleanup()

    def _cleanup(self) -> None:
        if self.server is not None:
            handle = self.server
            self.server = None
            try:
                handle.stop(self.args.shutdown_timeout)
            except Exception as exc:
                self._check(
                    "cleanup_owned_server_stopped",
                    False,
                    {"error": self._redact(f"{type(exc).__name__}: {exc}")},
                )
        root = self.temp_root
        if root is None:
            return
        last_error: OSError | None = None
        for _ in range(5):
            if not root.exists():
                break
            try:
                shutil.rmtree(root)
            except OSError as exc:
                last_error = exc
                time.sleep(0.2)
        removed = not root.exists()
        if not self._has_check("temp_dir_removed"):
            detail: dict[str, Any] = {"removed": removed}
            if not removed and last_error is not None:
                detail["error"] = self._redact(
                    f"{type(last_error).__name__}: {last_error}"
                )
            self._check("temp_dir_removed", removed, detail)

    def finish(self, started_monotonic: float) -> bool:
        checks = self.report["checks"]
        failed = [item["name"] for item in checks if not item["passed"]]
        present = {item["name"] for item in checks}
        missing = [name for name in EXPECTED_CHECKS if name not in present]
        passed = self.failure is None and not failed and not missing
        self.report["failure"] = self.failure
        self.report["summary"] = {
            "passed": passed,
            "checks_passed": sum(1 for item in checks if item["passed"]),
            "checks_failed": len(failed),
            "checks_expected": len(EXPECTED_CHECKS),
            "missing_expected_checks": missing,
            "duration_ms": int((time.monotonic() - started_monotonic) * 1000),
            "finished_at": _utc_now(),
            "production_ready": False,
            "claim": "isolated Temporal development-server persistence probe only; "
            "not production evidence",
        }
        return passed


def _base_report() -> dict[str, Any]:
    return {
        "schema": SCHEMA,
        "kind": KIND,
        "started_at": _utc_now(),
        "platform": {},
        "components": {
            "python": {
                "version": platform.python_version(),
                "implementation": platform.python_implementation(),
            },
            "temporal_sdk": {"name": "temporalio", "version": None},
            "temporal_cli": {},
        },
        "isolation": {},
        "checks": [],
        "failure": None,
        "summary": {},
        "limitations": list(LIMITATIONS),
    }


def _positive_seconds(value: str) -> float:
    try:
        parsed = float(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("must be a number") from exc
    if not math.isfinite(parsed) or parsed <= 0:
        raise argparse.ArgumentTypeError("must be a finite number greater than 0")
    return parsed


def _parse_args(argv: list[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Isolated Windows x64 Temporal development-server persistence "
        "probe (PK-A). Prints one redacted JSON report; never connects to a "
        "pre-existing server or talks to a model/desktop host."
    )
    parser.add_argument(
        "--temporal-bin",
        default="",
        help="Temporal CLI executable; default: DART_TEMPORAL_BIN or 'temporal' "
        "on PATH",
    )
    parser.add_argument(
        "--json-out",
        default="",
        help="optional path to also write the redacted JSON report",
    )
    parser.add_argument(
        "--startup-timeout",
        type=_positive_seconds,
        default=60.0,
        help="seconds to wait for each owned server to listen (default: 60)",
    )
    parser.add_argument(
        "--operation-timeout",
        type=_positive_seconds,
        default=45.0,
        help="seconds per SDK operation and workflow milestone (default: 45)",
    )
    parser.add_argument(
        "--shutdown-timeout",
        type=_positive_seconds,
        default=15.0,
        help="seconds to wait after stopping an owned server (default: 15)",
    )
    return parser.parse_args(argv)


async def _drive(runner: Runner) -> None:
    try:
        await runner.run()
    except ProbeFailure:
        return


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    started = time.monotonic()
    report = _base_report()
    runner = Runner(args, report)
    code = 0
    try:
        asyncio.run(_drive(runner))
    except KeyboardInterrupt:
        if runner.failure is None:
            runner.unexpected("interrupted", KeyboardInterrupt("probe interrupted"))
        runner._cleanup()
        code = 130
    except BaseException as exc:  # last-resort guard: still emit JSON below
        runner.unexpected("probe", exc)
        runner._cleanup()
        code = 1
    passed = runner.finish(started)
    if not passed and code == 0:
        code = 1
    text = json.dumps(report, indent=2, ensure_ascii=True)
    sys.stdout.write(text + "\n")
    sys.stdout.flush()
    if args.json_out:
        try:
            Path(args.json_out).expanduser().write_text(text + "\n", encoding="utf-8")
        except OSError as exc:
            sys.stderr.write(f"could not write --json-out file: {type(exc).__name__}\n")
            code = 1
    return code


if __name__ == "__main__":
    raise SystemExit(main())
