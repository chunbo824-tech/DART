"""Codex 0.179.0 native Hook observer, private spool and optional config writer (P3).

This module is a passive observer for Codex's native Hook mechanism.  It never
calls Codex, runs a model, grants an approval, changes tool input or writes any
Codex trust state.  Callers remain responsible for registering their durable
prelaunch ``SideEffectExposure`` through :mod:`dart_core.codex_events` before
launching a turn that might call arbitrary tools.

Generated configuration
-----------------------
:func:`write_hook_config` writes *only* the explicit ``config_path`` given by
the caller and creates its per-run ``spool`` directory.  It does not copy the
file to ``~/.codex``, a project ``.codex`` directory or ``config.toml`` and
never touches Hook trust/enable state.  The returned dict is the exact JSON
object written (``{"hooks": {...}}``) for Codex CLI 0.179.0's ``hooks.json``.

Handlers are explicit native ``type="command"`` entries with an absolute
Python executable and absolute observer script (including in
``commandWindows``), a bounded ``timeout`` and an all-event matcher.  The
Windows command uses PowerShell call syntax and single-quote escaping::

    & 'C:\\...\\python.exe' -B 'D:\\...\\dart_core\\codex_hooks.py' receive 'D:\\...\\spool'

``commandWindows`` is the Windows command; ``command`` is the equivalent POSIX
shell-quoted command (Codex's Windows runner uses ``commandWindows``).  Paths
containing spaces, Unicode or apostrophes are supported; control characters
are rejected.

Codex 0.179.0 runs Windows Hook commands at Low mandatory integrity.  The
spool directory is therefore prepared (on Windows) with a protected DACL for
the owner, SYSTEM and Administrators plus an inheritable Low mandatory
integrity label so the native receiver can write its frames while
normal-integrity callers can still read and validate them.  On Windows the
caller must supply a not-yet-existing spool path and a config outside it; an
existing directory or link is rejected without changing its ACL.  This does
not change Codex trust state or any other directory.

Configured events are ``SessionStart``, ``UserPromptSubmit``,
``PreModelRequest``, ``PostModelRequest``, ``PostToolUse``, ``SubagentStart``,
``SubagentStop`` and ``Stop``.  Codex 0.179.0 knows all eight names and
:func:`dart_core.codex_events.normalize_hook` allowlists all eight.  The two
model-request hooks therefore spool too, keeping only bounded ``request_id`` /
``thread_id`` / ``attempt_number`` / ``sampling_kind`` metadata and, for
``PostModelRequest``, ``status`` and allowlisted ``token_usage`` counters
(including ``cache_write_input_tokens``).  Raw prompts, errors, messages and
other native content are still dropped.  Do not use this observer as the only
progress signal for a turn.

Caller-owned setup: review the generated ``hooks.json`` yourself and have the
Codex user install/select it through Codex's supported local Hook
configuration, then trust it through Codex's own interactive hook review (run
the ``/hooks`` TUI command or accept Codex's "Hooks need review" prompt).  This
module never mints or writes trust tokens and callers must not use
``--dangerously-bypass-hook-trust`` or any other bypass flag.  This project's
tests only execute a local synthetic fixture through the generated command;
they do not perform this setup.

Receiver and spool
------------------
The configured command runs this file directly with ``receive <spool>`` (or
``python -m dart_core.codex_hooks receive <spool>``).  The receiver:

* reads at most 1 MiB of UTF-8 JSON from stdin and fails closed (no frame,
  stdout ``{}``, exit status 0) on oversize, malformed, duplicate-key, unknown
  or unsupported input;
* stores nothing from the raw payload.  It normalizes with
  :func:`dart_core.codex_events.normalize_hook` and only the returned
  allowlisted metadata (ids, kind, ``agent_type``, native parent ids and, for
  model-request hooks, bounded request/attempt/sampling metadata plus the
  post-request status and numeric token counters) is ever written to the
  spool;
* emits only the valid no-op stdout object ``{}`` and never a decision,
  approval, modified tool input or raw error;
* writes one complete frame to a private temporary file in the per-run spool
  directory, fsyncs it and atomically renames it to
  ``hook-<20-digit timestamp>-<32 hex random>.json`` (mode 0600 where the OS
  honours modes).  The caller must place ``spool`` in a per-run directory that
  is private to its user; no default or shared spool path exists.

Each frame is a JSON object with exactly ``version`` (1), ``observation_id``
and ``event`` (the normalized metadata).  :func:`read_hook_spool` yields
``(observation_id, event)`` pairs in lexicographic frame-name order.  The
observation id is the immutable frame name stem, so re-reading or re-ingesting
a frame keeps the same identity; two identical native deliveries are two
distinct frames with distinct ids (no content hashing or silent dropping of
legitimately repeated, e.g. resumed-session, events).  The reader strictly
validates names, file type, bounded size, UTF-8 JSON, frame fields and the
canonical normalized-event allowlist.  Bad, temp, oversized, unknown or
non-regular files are skipped and are never deleted or modified.  A bad spool
argument itself (missing, file, symlink/junction) raises ``ValueError``.  UTC
ledger time is added later by ``Store.transact`` during ingestion, never from
native payloads or spool filenames.
"""

from __future__ import annotations

import json
import os
import re
import secrets
import shlex
import stat
import sys
import tempfile
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any

if __package__ in (None, ""):
    # Direct execution from an installed checkout path: add the package parent
    # so ``dart_core.codex_events`` resolves without requiring PYTHONPATH.
    _package_root = str(Path(__file__).resolve().parent.parent)
    while _package_root in sys.path:
        sys.path.remove(_package_root)
    sys.path.insert(0, _package_root)
    from dart_core.codex_events import normalize_hook
else:
    from .codex_events import normalize_hook

__all__ = [
    "HOOK_EVENTS",
    "HOOK_TIMEOUT_SECONDS",
    "main",
    "read_hook_spool",
    "receive_hook",
    "write_hook_config",
]

# Native hook event names emitted into hooks.json for Codex CLI 0.179.0.
# All eight names are allowlisted by codex_events.normalize_hook, including
# PreModelRequest/PostModelRequest (bounded request metadata only).
HOOK_EVENTS: tuple[str, ...] = (
    "SessionStart",
    "UserPromptSubmit",
    "PreModelRequest",
    "PostModelRequest",
    "PostToolUse",
    "SubagentStart",
    "SubagentStop",
    "Stop",
)
HOOK_TIMEOUT_SECONDS = 10

_MAX_HOOK_INPUT_BYTES = 1_048_576
_MAX_FRAME_BYTES = 16_384
_FRAME_VERSION = 1
_FRAME_PREFIX = "hook-"
_FRAME_KEYS = frozenset({"version", "observation_id", "event"})
_OBSERVATION_ID_RE = re.compile(r"hook-[0-9]{20}-[0-9a-f]{32}")
_FRAME_NAME_RE = re.compile(r"(hook-[0-9]{20}-[0-9a-f]{32})\.json")
_TEMP_PREFIX = ".pending-hook-"
_FILE_ATTRIBUTE_REPARSE_POINT = getattr(
    stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400
)
_READ_CHUNK = 65_536


# ---------------------------------------------------------------------------
# Path and quoting helpers
# ---------------------------------------------------------------------------


def _path_text(value: Any, label: str) -> str:
    if not isinstance(value, (str, os.PathLike)):
        raise TypeError(f"{label} must be a filesystem path")
    raw = os.fspath(value)
    if not isinstance(raw, str):
        raise TypeError(f"{label} must be a text filesystem path")
    if not raw:
        raise ValueError(f"{label} must be a non-empty path")
    if any(ord(char) < 32 or ord(char) == 127 for char in raw):
        raise ValueError(f"{label} must not contain control characters")
    return raw


def _absolute_path(value: Any, label: str) -> Path:
    return Path(_path_text(value, label)).resolve()


def _is_reparse_point(result: os.stat_result) -> bool:
    return bool(
        getattr(result, "st_file_attributes", 0)
        & _FILE_ATTRIBUTE_REPARSE_POINT
    )


def _require_existing_spool(spool_path: Path) -> Path:
    try:
        info = os.lstat(spool_path)
    except OSError as exc:
        raise ValueError("spool must be an existing directory") from exc
    if not stat.S_ISDIR(info.st_mode) or _is_reparse_point(info):
        raise ValueError("spool must be a real directory, not a file or link")
    return spool_path


def _validate_unresolved_spool_leaf(
    value: Any,
) -> tuple[str, os.stat_result | None]:
    """Inspect the caller's un-resolved leaf before resolve() follows links."""

    raw = _path_text(value, "spool")
    unresolved = Path(raw)
    try:
        info = os.lstat(unresolved)
    except (FileNotFoundError, NotADirectoryError):
        return raw, None
    except OSError as exc:
        raise ValueError("spool must be an existing directory") from exc
    if not stat.S_ISDIR(info.st_mode) or _is_reparse_point(info):
        raise ValueError("spool must be a real directory, not a file or link")
    return raw, info


def _existing_spool_path(value: Any) -> Path:
    raw, info = _validate_unresolved_spool_leaf(value)
    if info is None:
        raise ValueError("spool must be an existing directory")
    return _require_existing_spool(_absolute_path(raw, "spool"))


def _powershell_quote(value: str) -> str:
    """Quote one literal for PowerShell; control characters were rejected."""

    return "'" + value.replace("'", "''") + "'"


def _command_windows(python_path: Path, script_path: Path, spool_path: Path) -> str:
    arguments = (
        _powershell_quote(str(python_path)),
        "-B",
        _powershell_quote(str(script_path)),
        "receive",
        _powershell_quote(str(spool_path)),
    )
    return "& " + " ".join(arguments)


def _command_posix(python_path: Path, script_path: Path, spool_path: Path) -> str:
    return shlex.join(
        [str(python_path), "-B", str(script_path), "receive", str(spool_path)]
    )


def _prepare_windows_spool(spool_path: Path) -> None:
    """Allow Low-integrity Windows Hook processes to write only this spool."""

    import ctypes
    import ctypes.wintypes as wt

    advapi32 = ctypes.WinDLL("advapi32", use_last_error=True)
    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel32.LocalFree.argtypes = [ctypes.c_void_p]
    kernel32.LocalFree.restype = ctypes.c_void_p
    advapi32.ConvertStringSecurityDescriptorToSecurityDescriptorW.argtypes = [
        wt.LPCWSTR,
        wt.DWORD,
        ctypes.POINTER(ctypes.c_void_p),
        ctypes.POINTER(wt.DWORD),
    ]
    advapi32.ConvertStringSecurityDescriptorToSecurityDescriptorW.restype = wt.BOOL
    advapi32.GetSecurityDescriptorDacl.argtypes = [
        ctypes.c_void_p,
        ctypes.POINTER(wt.BOOL),
        ctypes.POINTER(ctypes.c_void_p),
        ctypes.POINTER(wt.BOOL),
    ]
    advapi32.GetSecurityDescriptorDacl.restype = wt.BOOL
    advapi32.GetSecurityDescriptorSacl.argtypes = [
        ctypes.c_void_p,
        ctypes.POINTER(wt.BOOL),
        ctypes.POINTER(ctypes.c_void_p),
        ctypes.POINTER(wt.BOOL),
    ]
    advapi32.GetSecurityDescriptorSacl.restype = wt.BOOL
    advapi32.SetNamedSecurityInfoW.argtypes = [
        wt.LPWSTR,
        ctypes.c_int,
        wt.DWORD,
        ctypes.c_void_p,
        ctypes.c_void_p,
        ctypes.c_void_p,
        ctypes.c_void_p,
    ]
    advapi32.SetNamedSecurityInfoW.restype = wt.DWORD

    def apply(
        sddl: str,
        security_info: int,
        *,
        want_dacl: bool,
        want_sacl: bool,
    ) -> None:
        descriptor = ctypes.c_void_p()
        if not advapi32.ConvertStringSecurityDescriptorToSecurityDescriptorW(
            sddl, 1, ctypes.byref(descriptor), None
        ):
            raise ctypes.WinError(ctypes.get_last_error())
        try:
            present = wt.BOOL()
            defaulted = wt.BOOL()
            dacl = ctypes.c_void_p()
            sacl = ctypes.c_void_p()
            if want_dacl and not advapi32.GetSecurityDescriptorDacl(
                descriptor,
                ctypes.byref(present),
                ctypes.byref(dacl),
                ctypes.byref(defaulted),
            ):
                raise ctypes.WinError(ctypes.get_last_error())
            if want_sacl and not advapi32.GetSecurityDescriptorSacl(
                descriptor,
                ctypes.byref(present),
                ctypes.byref(sacl),
                ctypes.byref(defaulted),
            ):
                raise ctypes.WinError(ctypes.get_last_error())
            error = advapi32.SetNamedSecurityInfoW(
                str(spool_path),
                1,
                security_info,
                None,
                None,
                dacl if want_dacl else None,
                sacl if want_sacl else None,
            )
            if error:
                raise OSError(error, ctypes.FormatError(error))
        finally:
            kernel32.LocalFree(descriptor)

    # Owner/SYSTEM/Administrators only, protected from inheritance, matching
    # the mode=0700 intent on POSIX.  Establish the DACL first so an existing
    # directory owned by the caller gains WRITE_OWNER before the label update.
    apply(
        "D:P(A;OICI;FA;;;OW)(A;OICI;FA;;;SY)(A;OICI;FA;;;BA)",
        0x00000004 | 0x80000000,
        want_dacl=True,
        want_sacl=False,
    )
    # Inheritable Low mandatory label with no-write-up policy.
    apply(
        "S:(ML;OICI;NW;;;LW)",
        0x00000010,
        want_dacl=False,
        want_sacl=True,
    )


# ---------------------------------------------------------------------------
# Optional reviewed hooks.json writer
# ---------------------------------------------------------------------------


def _write_atomic_bytes(final_path: Path, data: bytes, *, prefix: str) -> None:
    """Write *data* to a sibling temp file, fsync it, then atomically replace."""

    handle, temp_name = tempfile.mkstemp(
        prefix=prefix, suffix=".tmp", dir=str(final_path.parent)
    )
    temp_path = Path(temp_name)
    try:
        try:
            view = memoryview(data)
            while view:
                written = os.write(handle, view)
                if written <= 0:
                    raise OSError("short write")
                view = view[written:]
            os.fsync(handle)
        finally:
            os.close(handle)
        os.replace(temp_path, final_path)
    except BaseException:
        try:
            temp_path.unlink()
        except OSError:
            pass
        raise
    # Best-effort directory durability on POSIX (not available on Windows).
    if hasattr(os, "O_DIRECTORY"):
        try:
            dir_fd = os.open(
                str(final_path.parent),
                os.O_RDONLY | getattr(os, "O_DIRECTORY", 0),
            )
        except OSError:
            return
        try:
            os.fsync(dir_fd)
        except OSError:
            pass
        finally:
            os.close(dir_fd)


def write_hook_config(
    spool: Path,
    config_path: Path,
    *,
    python_executable: Path | None = None,
) -> dict[str, Any]:
    """Create the per-run private spool and write a reviewed hooks.json file.

    Only ``config_path`` (explicit file) and ``spool`` (explicit directory) are
    written.  No global/project Codex config, trust state or bypass setting is
    read, modified or created.  Existing files at ``config_path`` are replaced
    atomically with the generated JSON; the returned dict equals that JSON.
    On Windows ``spool`` must be a not-yet-existing path (created here with a
    non-existing leaf) and ``config_path`` must be outside it; existing
    directories and reparse points are rejected without ACL changes.  POSIX
    continues to accept an existing real spool directory.
    """

    raw_spool, spool_info = _validate_unresolved_spool_leaf(spool)
    config_file = _absolute_path(config_path, "config_path")
    if os.path.lexists(config_file) and config_file.is_dir():
        raise ValueError("config_path must not be an existing directory")
    config_parent = config_file.parent
    if os.path.lexists(config_parent) and not config_parent.is_dir():
        raise ValueError("config_path parent must be a directory")

    if python_executable is None:
        if not sys.executable:
            raise ValueError("cannot determine the Python executable path")
        python_path = _absolute_path(sys.executable, "python_executable")
    else:
        python_path = _absolute_path(python_executable, "python_executable")
    script_path = _absolute_path(__file__, "receiver script")

    if os.name == "nt":
        if spool_info is not None:
            raise ValueError("spool must be a new directory on Windows")
        spool_path = _absolute_path(raw_spool, "spool")
        if config_file == spool_path or config_file.is_relative_to(spool_path):
            raise ValueError("config_path must not be inside the spool directory")
        if os.path.lexists(spool_path):
            raise ValueError("spool must be a new directory on Windows")
        try:
            spool_path.mkdir(parents=True, exist_ok=False, mode=0o700)
        except OSError as exc:
            raise ValueError("spool directory could not be created") from exc
        spool_path = _require_existing_spool(spool_path)
        try:
            _prepare_windows_spool(spool_path)
        except OSError as exc:
            raise ValueError(
                "spool directory could not be prepared for Windows hooks"
            ) from exc
    else:
        spool_path = _absolute_path(raw_spool, "spool")
        if config_file == spool_path:
            raise ValueError("config_path must name a file, not the spool directory")
        if os.path.lexists(spool_path):
            spool_path = _require_existing_spool(spool_path)
        else:
            try:
                spool_path.mkdir(parents=True, exist_ok=True, mode=0o700)
            except OSError as exc:
                raise ValueError("spool directory could not be created") from exc
            spool_path = _require_existing_spool(spool_path)
            try:
                os.chmod(spool_path, 0o700)
            except OSError:
                pass

    try:
        config_parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    except OSError as exc:
        raise ValueError("config_path parent could not be created") from exc
    if not config_parent.is_dir():
        raise ValueError("config_path parent must be a directory")

    windows_command = _command_windows(python_path, script_path, spool_path)
    posix_command = _command_posix(python_path, script_path, spool_path)
    config: dict[str, Any] = {"hooks": {}}
    for event_name in HOOK_EVENTS:
        config["hooks"][event_name] = [
            {
                "matcher": ".*",
                "hooks": [
                    {
                        "type": "command",
                        "command": posix_command,
                        "commandWindows": windows_command,
                        "timeout": HOOK_TIMEOUT_SECONDS,
                    }
                ],
            }
        ]

    encoded = (
        json.dumps(config, ensure_ascii=False, indent=2, allow_nan=False) + "\n"
    ).encode("utf-8")
    _write_atomic_bytes(config_file, encoded, prefix=".hooks-")
    return config


# ---------------------------------------------------------------------------
# Strict JSON / normalized-event validation
# ---------------------------------------------------------------------------


def _no_duplicate_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON object key")
        result[key] = value
    return result


def _reject_json_constant(value: str) -> Any:
    raise ValueError("non-standard JSON constant")


def _loads_strict(text: str) -> Any:
    return json.loads(
        text,
        object_pairs_hook=_no_duplicate_object,
        parse_constant=_reject_json_constant,
    )


def _canonical_normalized_hook(event: Any) -> dict[str, Any] | None:
    """Return a fresh normalized event iff *event* exactly matches the allowlist.

    Re-normalizing a sanitized event must preserve every allowlisted field,
    including model-request ``sampling_kind`` / ``attempt_number`` / status /
    ``token_usage`` (with ``cache_write_input_tokens``); the sanitized event's
    ``kind`` is its hook name and is passed back as ``hook_event_name``.
    """

    if not isinstance(event, dict):
        return None
    kind = event.get("kind")
    if not isinstance(kind, str):
        return None
    native: dict[str, Any] = {"hook_event_name": kind}
    for key, value in event.items():
        if key != "kind":
            native[key] = value
    normalized = normalize_hook(native)
    if normalized is None or normalized != event:
        return None
    return normalized


# ---------------------------------------------------------------------------
# Receiver
# ---------------------------------------------------------------------------


def _decode_and_normalize(raw: bytes) -> dict[str, Any] | None:
    try:
        text = raw.decode("utf-8-sig")
    except UnicodeDecodeError:
        return None
    try:
        payload = _loads_strict(text)
    except (ValueError, TypeError, RecursionError):
        return None
    try:
        normalized = normalize_hook(payload)
    except (ValueError, TypeError):
        return None
    if normalized is None:
        return None
    # Defensive revalidation before any spool write.
    return _canonical_normalized_hook(normalized)


def receive_hook(spool: Path, raw: bytes | bytearray | memoryview | str) -> str | None:
    """Normalize one native Hook input and atomically spool it.

    Returns the new stable observation id, or ``None`` when the input is
    invalid/unsupported and nothing is written.  ``spool`` must already be a real
    existing directory (see :func:`write_hook_config`); invalid spool paths
    raise ``ValueError``.  Raw input is never logged or persisted.
    """

    spool_path = _existing_spool_path(spool)
    if isinstance(raw, str):
        try:
            data = raw.encode("utf-8")
        except UnicodeEncodeError:
            return None
    elif isinstance(raw, (bytes, bytearray, memoryview)):
        data = bytes(raw)
    else:
        raise TypeError("raw hook input must be bytes or str")
    if not data or len(data) > _MAX_HOOK_INPUT_BYTES:
        return None
    event = _decode_and_normalize(data)
    if event is None:
        return None

    for _ in range(16):
        stamp = time.time_ns() % (10**20)
        observation_id = f"hook-{stamp:020d}-{secrets.token_hex(16)}"
        if _OBSERVATION_ID_RE.fullmatch(observation_id) is None:
            continue
        final_path = spool_path / f"{observation_id}.json"
        if os.path.lexists(final_path):
            continue
        frame = {
            "version": _FRAME_VERSION,
            "observation_id": observation_id,
            "event": event,
        }
        encoded = json.dumps(
            frame,
            ensure_ascii=True,
            separators=(",", ":"),
            allow_nan=False,
        ).encode("ascii")
        if len(encoded) > _MAX_FRAME_BYTES:
            return None
        try:
            _write_atomic_bytes(final_path, encoded, prefix=_TEMP_PREFIX)
        except FileExistsError:
            continue
        return observation_id
    raise RuntimeError("unable to allocate a spool frame identity")


def _read_regular_file_bounded(path: Path, limit: int) -> bytes | None:
    """Read a bounded real regular file without following links; never mutates."""

    try:
        info = os.lstat(path)
    except OSError:
        return None
    if not stat.S_ISREG(info.st_mode) or _is_reparse_point(info):
        return None
    if info.st_size <= 0 or info.st_size > limit:
        return None
    flags = os.O_RDONLY
    flags |= getattr(os, "O_BINARY", 0)
    flags |= getattr(os, "O_NOFOLLOW", 0)
    try:
        fd = os.open(path, flags)
    except OSError:
        return None
    try:
        handle_info = os.fstat(fd)
        if not stat.S_ISREG(handle_info.st_mode) or _is_reparse_point(handle_info):
            return None
        if handle_info.st_size <= 0 or handle_info.st_size > limit:
            return None
        chunks: list[bytes] = []
        remaining = limit + 1
        while remaining > 0:
            chunk = os.read(fd, min(_READ_CHUNK, remaining))
            if not chunk:
                break
            chunks.append(chunk)
            remaining -= len(chunk)
        data = b"".join(chunks)
    except OSError:
        return None
    finally:
        os.close(fd)
    if not data or len(data) > limit:
        return None
    if len(data) != handle_info.st_size or len(data) != info.st_size:
        # The frame changed while it was being read; it is not verified.
        return None
    return data


def _parse_frame(path: Path, observation_id: str) -> dict[str, Any] | None:
    data = _read_regular_file_bounded(path, _MAX_FRAME_BYTES)
    if data is None:
        return None
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError:
        return None
    try:
        frame = _loads_strict(text)
    except (ValueError, TypeError, RecursionError):
        return None
    if not isinstance(frame, dict) or frozenset(frame.keys()) != _FRAME_KEYS:
        return None
    version = frame.get("version")
    if isinstance(version, bool) or not isinstance(version, int):
        return None
    if version != _FRAME_VERSION:
        return None
    if frame.get("observation_id") != observation_id:
        return None
    event = _canonical_normalized_hook(frame.get("event"))
    if event is None:
        return None
    return event


def _iter_spool(spool_path: Path) -> Iterator[tuple[str, dict[str, Any]]]:
    with os.scandir(spool_path) as scanner:
        entries = sorted(
            ((entry.name, entry.path) for entry in scanner),
            key=lambda item: item[0],
        )
    for name, raw_path in entries:
        match = _FRAME_NAME_RE.fullmatch(name)
        if match is None:
            continue
        observation_id = match.group(1)
        event = _parse_frame(Path(raw_path), observation_id)
        if event is None:
            continue
        yield observation_id, event


def read_hook_spool(spool: Path) -> Iterator[tuple[str, dict[str, Any]]]:
    """Iterate ``(stable observation id, normalized event)`` pairs from a spool.

    The spool must be an existing real directory (``ValueError`` otherwise).
    Frames are read in lexicographic filename order.  Malformed, oversized,
    misnamed, non-regular or non-canonical files are ignored in place and are
    never deleted or repaired.
    """

    spool_path = _existing_spool_path(spool)
    return _iter_spool(spool_path)


# ---------------------------------------------------------------------------
# CLI entry point (configured by write_hook_config as ``... receive <spool>``)
# ---------------------------------------------------------------------------


def _read_bounded_stdin() -> bytes | None:
    stream = getattr(sys.stdin, "buffer", sys.stdin)
    chunks: list[bytes] = []
    total = 0
    while True:
        remaining = _MAX_HOOK_INPUT_BYTES + 1 - total
        if remaining <= 0:
            return None
        try:
            chunk = stream.read(min(_READ_CHUNK, remaining))
        except Exception:
            return None
        if not chunk:
            break
        if isinstance(chunk, str):
            try:
                chunk = chunk.encode("utf-8")
            except UnicodeEncodeError:
                return None
        if not isinstance(chunk, (bytes, bytearray, memoryview)):
            return None
        piece = bytes(chunk)
        total += len(piece)
        if total > _MAX_HOOK_INPUT_BYTES:
            return None
        chunks.append(piece)
    return b"".join(chunks)


def main(argv: list[str] | None = None) -> int:
    """Hook receiver CLI: ``codex_hooks.py receive <spool>``.

    Always prints only the non-blocking no-op object ``{}`` and exits 0,
    regardless of malformed/oversize/unsupported input or a bad spool path.
    It never emits approvals, tool changes, denial decisions or raw errors.
    """

    try:
        arguments = list(sys.argv[1:] if argv is None else argv)
        if len(arguments) == 2 and arguments[0] == "receive":
            raw = _read_bounded_stdin()
            if raw:
                try:
                    receive_hook(Path(arguments[1]), raw)
                except Exception:
                    pass
    except Exception:
        pass
    try:
        buffer = getattr(sys.stdout, "buffer", None)
        if buffer is not None:
            buffer.write(b"{}\n")
            buffer.flush()
        else:
            sys.stdout.write("{}\n")
            sys.stdout.flush()
    except Exception:
        pass
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
