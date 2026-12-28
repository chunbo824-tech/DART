"""P3 tests for the native Codex Hook observer, config writer and private spool.

All hooks are local synthetic fixtures sent to the real receiver subprocess
(and, on Windows, through the generated PowerShell ``commandWindows``).  No
Codex CLI, model, network, Hook trust state, global config or real side effect
is used.  The caller's live Codex smoke test is separate.
"""

from __future__ import annotations

import json
import os
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import dart_core.codex_hooks as codex_hooks
from dart_core.codex_events import normalize_hook
from dart_core.codex_hooks import (
    HOOK_EVENTS,
    HOOK_TIMEOUT_SECONDS,
    read_hook_spool,
    receive_hook,
    write_hook_config,
)

CHECKOUT_ROOT = Path(__file__).resolve().parents[1]
SCRIPT_PATH = (CHECKOUT_ROOT / "dart_core" / "codex_hooks.py").resolve()
POWERSHELL = (
    shutil.which("powershell.exe")
    or shutil.which("pwsh.exe")
    or shutil.which("powershell")
)
LOW_INTEGRITY_LAUNCHER = "\n".join(
    [
        "import ctypes",
        "import ctypes.wintypes as wt",
        "import subprocess",
        "import sys",
        "",
        "advapi32 = ctypes.WinDLL('advapi32', use_last_error=True)",
        "kernel32 = ctypes.WinDLL('kernel32', use_last_error=True)",
        "kernel32.GetCurrentProcess.restype = wt.HANDLE",
        "kernel32.CloseHandle.argtypes = [wt.HANDLE]",
        "kernel32.LocalFree.argtypes = [ctypes.c_void_p]",
        "advapi32.OpenProcessToken.argtypes = [wt.HANDLE, wt.DWORD, ctypes.POINTER(wt.HANDLE)]",
        "advapi32.OpenProcessToken.restype = wt.BOOL",
        "advapi32.ConvertStringSidToSidW.argtypes = [wt.LPCWSTR, ctypes.POINTER(ctypes.c_void_p)]",
        "advapi32.ConvertStringSidToSidW.restype = wt.BOOL",
        "advapi32.GetLengthSid.argtypes = [ctypes.c_void_p]",
        "advapi32.GetLengthSid.restype = wt.DWORD",
        "advapi32.SetTokenInformation.argtypes = [wt.HANDLE, ctypes.c_int, ctypes.c_void_p, wt.DWORD]",
        "advapi32.SetTokenInformation.restype = wt.BOOL",
        "",
        "class SID_AND_ATTRIBUTES(ctypes.Structure):",
        "    _fields_ = [('Sid', ctypes.c_void_p), ('Attributes', wt.DWORD)]",
        "",
        "class TOKEN_MANDATORY_LABEL(ctypes.Structure):",
        "    _fields_ = [('Label', SID_AND_ATTRIBUTES)]",
        "",
        "token = wt.HANDLE()",
        "if not advapi32.OpenProcessToken(kernel32.GetCurrentProcess(), 0x0008 | 0x0080, ctypes.byref(token)):",
        "    raise ctypes.WinError(ctypes.get_last_error())",
        "sid = ctypes.c_void_p()",
        "if not advapi32.ConvertStringSidToSidW('S-1-16-4096', ctypes.byref(sid)):",
        "    raise ctypes.WinError(ctypes.get_last_error())",
        "label = TOKEN_MANDATORY_LABEL()",
        "label.Label.Sid = sid",
        "label.Label.Attributes = 0x20",
        "if not advapi32.SetTokenInformation(token, 25, ctypes.byref(label), ctypes.sizeof(label) + advapi32.GetLengthSid(sid)):",
        "    raise ctypes.WinError(ctypes.get_last_error())",
        "kernel32.LocalFree(sid)",
        "kernel32.CloseHandle(token)",
        "raw = sys.stdin.buffer.read()",
        "completed = subprocess.run([sys.argv[1], '-NoProfile', '-NonInteractive', '-Command', sys.argv[2]], input=raw, stdout=subprocess.PIPE, stderr=subprocess.PIPE)",
        "sys.stdout.buffer.write(completed.stdout)",
        "sys.stderr.buffer.write(completed.stderr)",
        "raise SystemExit(completed.returncode)",
    ]
)


def clean_env() -> dict[str, str]:
    env = {
        key: value
        for key, value in os.environ.items()
        if key.upper() not in {"PYTHONPATH", "PYTHONHOME", "PYTHONSTARTUP"}
    }
    return env


def snapshot_tree(root: Path) -> dict[str, tuple[str, bytes | str | None]]:
    result: dict[str, tuple[str, bytes | str | None]] = {}
    for path in sorted(root.rglob("*")):
        relative = str(path.relative_to(root))
        if path.is_symlink():
            try:
                result[relative] = ("link", os.readlink(path))
            except OSError:
                result[relative] = ("link", None)
        elif path.is_dir():
            result[relative] = ("dir", None)
        elif path.is_file():
            result[relative] = ("file", path.read_bytes())
        else:
            result[relative] = ("other", None)
    return result


def make_directory_link(link: Path, target: Path) -> bool:
    try:
        os.symlink(target, link, target_is_directory=True)
        return True
    except (OSError, NotImplementedError):
        pass
    if os.name != "nt":
        return False
    completed = subprocess.run(
        ["cmd.exe", "/d", "/c", "mklink", "/J", str(link), str(target)],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        timeout=15,
        check=False,
    )
    return completed.returncode == 0 and os.path.lexists(link)


def run_receiver_script(
    spool: Path,
    payload: bytes | str | dict[str, object],
    *,
    script: Path = SCRIPT_PATH,
    cwd: Path | None = None,
    timeout: int = 30,
) -> subprocess.CompletedProcess[bytes]:
    if isinstance(payload, dict):
        payload = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    elif isinstance(payload, str):
        payload = payload.encode("utf-8")
    return subprocess.run(
        [sys.executable, "-B", str(script), "receive", str(spool)],
        input=payload,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        cwd=str(cwd or CHECKOUT_ROOT),
        env=clean_env(),
        timeout=timeout,
    )


def valid_native(kind: str, **extra: object) -> dict[str, object]:
    payload: dict[str, object] = {
        "hook_event_name": kind,
        "session_id": "sess-1",
        "turn_id": "turn-1",
        "tool_use_id": "toolu-1",
        "agent_id": "agent-1",
        "agent_type": "explorer",
        "parent_tool_use_id": "toolu-parent",
        "parent_agent_id": "agent-parent",
        # Raw native content that must never reach the spool or ledger.
        "prompt": "SECRET_PROMPT_MARKER",
        "transcript_path": "C:\\SECRET_TRANSCRIPT_MARKER\\rollout.jsonl",
        "cwd": "C:\\SECRET_CWD_MARKER",
        "tool_input": {"command": "SECRET_TOOL_INPUT_MARKER"},
        "tool_response": "SECRET_TOOL_OUTPUT_MARKER",
        "last_assistant_message": "SECRET_ASSISTANT_MESSAGE_MARKER",
        "message": "SECRET_MESSAGE_MARKER",
        "error": "SECRET_ERROR_MARKER",
        "api_key": "SECRET_CREDENTIAL_MARKER",
    }
    payload.update(extra)
    return payload


def valid_model_native(
    event_name: str, sampling_kind: str, **extra: object
) -> dict[str, object]:
    payload = valid_native(event_name, **extra)
    # Native model-request payloads carry SamplingKind in ``kind``.
    payload["kind"] = sampling_kind
    return payload


SECRET_MARKERS = (
    "SECRET_PROMPT_MARKER",
    "SECRET_TRANSCRIPT_MARKER",
    "SECRET_CWD_MARKER",
    "SECRET_TOOL_INPUT_MARKER",
    "SECRET_TOOL_OUTPUT_MARKER",
    "SECRET_ASSISTANT_MESSAGE_MARKER",
    "SECRET_MESSAGE_MARKER",
    "SECRET_ERROR_MARKER",
    "SECRET_CREDENTIAL_MARKER",
)


def assert_no_markers(
    test: unittest.TestCase, data: bytes | str, markers: tuple[str, ...]
) -> None:
    if isinstance(data, str):
        data = data.encode("utf-8")
    for marker in markers:
        test.assertNotIn(marker.encode("utf-8"), data)


class CodexHookTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name).resolve()
        self.elsewhere = self.root / "elsewhere"
        self.elsewhere.mkdir()

    def make_spool(
        self,
        name: str = "run 'quoted' ü 空间",
        config_name: str = "config",
    ) -> tuple[Path, Path]:
        spool = self.root / name / "spool"
        config = self.root / config_name / "hooks.json"
        write_hook_config(spool, config, python_executable=Path(sys.executable))
        return spool, config

    # ------------------------------------------------------------------
    # Optional reviewed hooks.json writer
    # ------------------------------------------------------------------
    def test_write_hook_config_is_absolute_quoted_and_writes_no_trust_or_global_config(
        self,
    ) -> None:
        fake_home = self.root / "fake-home"
        fake_home.mkdir()
        fake_codex = fake_home / ".codex"
        fake_python = self.root / "Python 'runtime' ü" / "python.exe"
        spool = self.root / "run 'quoted' ü 空间" / "spool"
        config_file = self.root / "reviewed hooks 'local' ü" / "hooks.json"
        config_file.parent.mkdir(parents=True)
        sibling = config_file.parent / "keep.txt"
        sibling.write_text("KEEP_SIBLING", encoding="utf-8")
        env = {
            "HOME": str(fake_home),
            "USERPROFILE": str(fake_home),
            "CODEX_HOME": str(fake_codex),
            "APPDATA": str(fake_home / "AppData"),
        }
        with mock.patch.dict(os.environ, env):
            config = write_hook_config(
                spool, config_file, python_executable=fake_python
            )

        self.assertEqual(set(config), {"hooks"})
        self.assertEqual(list(config["hooks"]), list(HOOK_EVENTS))
        self.assertEqual(
            list(HOOK_EVENTS),
            [
                "SessionStart",
                "UserPromptSubmit",
                "PreModelRequest",
                "PostModelRequest",
                "PostToolUse",
                "SubagentStart",
                "SubagentStop",
                "Stop",
            ],
        )
        self.assertEqual(
            json.loads(config_file.read_text(encoding="utf-8")), config
        )
        self.assertEqual(
            config_file.read_text(encoding="utf-8"),
            json.dumps(config, ensure_ascii=False, indent=2) + "\n",
        )
        raw_text = config_file.read_text(encoding="utf-8")
        self.assertIn("空间", raw_text)
        self.assertIn("ü", raw_text)
        self.assertNotIn("\\u7a7a", raw_text)

        resolved_python = fake_python.resolve()
        resolved_spool = spool.resolve()
        expected_windows = (
            "& '"
            + str(resolved_python).replace("'", "''")
            + "' -B '"
            + str(SCRIPT_PATH).replace("'", "''")
            + "' receive '"
            + str(resolved_spool).replace("'", "''")
            + "'"
        )
        expected_posix = shlex.join(
            [
                str(resolved_python),
                "-B",
                str(SCRIPT_PATH),
                "receive",
                str(resolved_spool),
            ]
        )
        for event_name in HOOK_EVENTS:
            groups = config["hooks"][event_name]
            self.assertEqual(len(groups), 1)
            group = groups[0]
            self.assertEqual(group["matcher"], ".*")
            self.assertEqual(len(group["hooks"]), 1)
            handler = group["hooks"][0]
            self.assertEqual(
                set(handler),
                {"type", "command", "commandWindows", "timeout"},
            )
            self.assertEqual(handler["type"], "command")
            self.assertEqual(handler["timeout"], HOOK_TIMEOUT_SECONDS)
            self.assertIsInstance(handler["timeout"], int)
            self.assertGreater(handler["timeout"], 0)
            self.assertLessEqual(handler["timeout"], 30)
            self.assertEqual(handler["commandWindows"], expected_windows)
            self.assertEqual(handler["command"], expected_posix)
            self.assertTrue(handler["commandWindows"].startswith("& '"))
            self.assertIn("''runtime''", handler["commandWindows"])
            self.assertIn("''quoted''", handler["commandWindows"])

        # No trust, enable/bypass flags or global/project Codex configuration.
        lower = raw_text.lower()
        for forbidden in ("trust", "bypass", "dangerously", "enabled"):
            self.assertNotIn(forbidden, lower)
        self.assertEqual(list(fake_home.rglob("*")), [])
        self.assertFalse(fake_codex.exists())
        self.assertEqual(
            sorted(path.name for path in config_file.parent.iterdir()),
            ["hooks.json", "keep.txt"],
        )
        self.assertEqual(sibling.read_text(encoding="utf-8"), "KEEP_SIBLING")
        self.assertEqual(spool.resolve(), resolved_spool)
        self.assertEqual(list(spool.iterdir()), [])
        self.assertEqual(
            [path for path in self.root.rglob("*") if path.name == ".codex"],
            [],
        )
        self.assertEqual(
            [path for path in self.root.rglob("*") if path.name == "config.toml"],
            [],
        )

        # Default interpreter is the absolute running Python; relative-ish
        # script path is always emitted as an absolute path.
        spool2 = self.root / "spool-default"
        config2_file = self.root / "config-default" / "hooks.json"
        config2 = write_hook_config(spool2, config2_file)
        handler2 = config2["hooks"]["Stop"][0]["hooks"][0]
        expected_default = (
            "& '"
            + str(Path(sys.executable).resolve()).replace("'", "''")
            + "' -B '"
            + str(SCRIPT_PATH).replace("'", "''")
            + "' receive '"
            + str(spool2.resolve()).replace("'", "''")
            + "'"
        )
        self.assertEqual(handler2["commandWindows"], expected_default)
        self.assertEqual(
            json.loads(config2_file.read_text(encoding="utf-8")), config2
        )

    def test_write_hook_config_validates_paths_without_side_effects(self) -> None:
        cfg = self.root / "cfg" / "hooks.json"
        existing_file = self.root / "not-a-dir"
        existing_file.write_bytes(b"KEEP_FILE")
        with self.assertRaises(ValueError):
            write_hook_config(
                existing_file, cfg, python_executable=Path(sys.executable)
            )
        self.assertEqual(existing_file.read_bytes(), b"KEEP_FILE")
        self.assertFalse(cfg.exists())

        config_directory = self.root / "cfg-is-dir"
        config_directory.mkdir()
        not_created_spool = self.root / "spool-config-dir"
        with self.assertRaises(ValueError):
            write_hook_config(
                not_created_spool,
                config_directory,
                python_executable=Path(sys.executable),
            )
        self.assertFalse(not_created_spool.exists())

        parent_file = self.root / "parent-is-file"
        parent_file.write_bytes(b"PARENT")
        not_created_spool2 = self.root / "spool-parent-file"
        with self.assertRaises(ValueError):
            write_hook_config(
                not_created_spool2,
                parent_file / "hooks.json",
                python_executable=Path(sys.executable),
            )
        self.assertFalse(not_created_spool2.exists())

        spool_ctrl = self.root / "spool-control"
        with self.assertRaises(ValueError):
            write_hook_config(
                spool_ctrl,
                self.root / "cfg-control\nnew" / "hooks.json",
                python_executable=Path(sys.executable),
            )
        self.assertFalse(spool_ctrl.exists())
        with self.assertRaises(ValueError):
            write_hook_config(
                self.root / "spool\nnew",
                self.root / "cfg-control" / "hooks.json",
                python_executable=Path(sys.executable),
            )
        self.assertFalse((self.root / "spool\nnew").exists())
        with self.assertRaises(ValueError):
            write_hook_config(
                spool_ctrl,
                self.root / "cfg-control" / "hooks.json",
                python_executable=self.root / "python\n.exe",
            )
        self.assertFalse(spool_ctrl.exists())

        # Symlinked spool directories are rejected (where the OS permits links).
        real_spool = self.root / "real-spool"
        real_spool.mkdir()
        real_spool_snapshot = snapshot_tree(real_spool)
        real_spool_acl = None
        if os.name == "nt":
            real_spool_acl = subprocess.run(
                ["icacls", str(real_spool)],
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                check=True,
            ).stdout
        linked_spool = self.root / "linked-spool"
        if make_directory_link(linked_spool, real_spool):
            with self.assertRaises(ValueError):
                write_hook_config(
                    linked_spool,
                    self.root / "cfg-link" / "hooks.json",
                    python_executable=Path(sys.executable),
                )
            self.assertFalse((self.root / "cfg-link" / "hooks.json").exists())
            with self.assertRaises(ValueError):
                read_hook_spool(linked_spool)
            with self.assertRaises(ValueError):
                receive_hook(linked_spool, json.dumps(valid_native("Stop")))
            self.assertEqual(snapshot_tree(real_spool), real_spool_snapshot)
            if real_spool_acl is not None:
                self.assertEqual(
                    subprocess.run(
                        ["icacls", str(real_spool)],
                        stdout=subprocess.PIPE,
                        stderr=subprocess.PIPE,
                        check=True,
                    ).stdout,
                    real_spool_acl,
                )

    @unittest.skipUnless(os.name == "nt", "Windows-only new-spool policy")
    def test_windows_write_hook_config_rejects_existing_spool_and_inner_config(
        self,
    ) -> None:
        cfg = self.root / "cfg-new-policy" / "hooks.json"
        for label, sentinel in (("empty", False), ("nonempty", True)):
            with self.subTest(existing=label):
                existing = self.root / f"existing-spool-{label}"
                existing.mkdir()
                if sentinel:
                    (existing / "keep.txt").write_text("KEEP", encoding="utf-8")
                before = snapshot_tree(existing)
                acl_before = subprocess.run(
                    ["icacls", str(existing)],
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    check=True,
                ).stdout
                with self.assertRaises(ValueError):
                    write_hook_config(
                        existing,
                        cfg,
                        python_executable=Path(sys.executable),
                    )
                self.assertEqual(snapshot_tree(existing), before)
                acl_after = subprocess.run(
                    ["icacls", str(existing)],
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    check=True,
                ).stdout
                self.assertEqual(acl_after, acl_before)
                self.assertFalse(cfg.exists())

        spool = self.root / "new-spool-inner-config"
        for config in (spool / "hooks.json", spool / "nested" / "hooks.json"):
            with self.subTest(config=str(config)):
                with self.assertRaises(ValueError):
                    write_hook_config(
                        spool,
                        config,
                        python_executable=Path(sys.executable),
                    )
                self.assertFalse(spool.exists())
                self.assertFalse(config.exists())

    # ------------------------------------------------------------------
    # Real receiver subprocess and generated PowerShell commandWindows
    # ------------------------------------------------------------------
    @unittest.skipUnless(
        os.name == "nt" and POWERSHELL is not None,
        "Windows PowerShell is required for commandWindows execution",
    )
    def test_powershell_command_windows_round_trip_through_installed_path_receiver(
        self,
    ) -> None:
        # Stage a copy under a path with spaces, apostrophes and Unicode so
        # both the generated interpreter/script quoting and direct execution
        # from an installed path are exercised, not just this checkout's path.
        staged_parent = self.root / "installed 'hooks' ü 空间"
        staged = staged_parent / "dart-core"
        staged.mkdir(parents=True)
        shutil.copytree(
            CHECKOUT_ROOT / "dart_core",
            staged / "dart_core",
            ignore=shutil.ignore_patterns("__pycache__", "*.pyc", "*.pyo"),
        )
        staged_script = (staged / "dart_core" / "codex_hooks.py").resolve()
        spool = staged_parent / "run 'one' ü 空间" / "spool"
        config_file = staged_parent / "reviewed 'local' ü" / "hooks.json"
        snippet = "\n".join(
            [
                "import json, sys",
                "from pathlib import Path",
                "from dart_core.codex_hooks import write_hook_config",
                "cfg = write_hook_config(Path(sys.argv[1]), Path(sys.argv[2]), python_executable=Path(sys.executable))",
                "print(json.dumps(cfg['hooks']['PostToolUse'][0]['hooks'][0]['commandWindows']))",
            ]
        )
        generated = subprocess.run(
            [
                sys.executable,
                "-B",
                "-c",
                snippet,
                str(spool),
                str(config_file),
            ],
            cwd=str(staged),
            env=clean_env(),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=30,
        )
        self.assertEqual(generated.returncode, 0, generated.stderr.decode("utf-8", "replace"))
        command_windows = json.loads(generated.stdout.decode("ascii").strip())
        expected_python = "'" + str(Path(sys.executable).resolve()).replace("'", "''") + "'"
        expected_script = "'" + str(staged_script).replace("'", "''") + "'"
        expected_spool = "'" + str(spool.resolve()).replace("'", "''") + "'"
        self.assertEqual(
            command_windows,
            f"& {expected_python} -B {expected_script} receive {expected_spool}",
        )
        self.assertIn("''hooks''", command_windows)
        self.assertIn("''one''", command_windows)
        self.assertIn("空间", command_windows)
        self.assertIn("ü", command_windows)
        self.assertFalse(any(path.name == ".codex" for path in staged_parent.rglob("*")))
        self.assertFalse(any(path.name == "config.toml" for path in staged_parent.rglob("*")))
        staged_before = snapshot_tree(staged)

        first_payload = valid_native(
            "PostToolUse", tool_response="SECRET_POWERSHELL_OUTPUT"
        )
        completed_powershell = subprocess.run(
            [
                POWERSHELL,
                "-NoProfile",
                "-NonInteractive",
                "-Command",
                command_windows,
            ],
            input=json.dumps(first_payload).encode("utf-8"),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            cwd=str(self.root),
            env=clean_env(),
            timeout=45,
        )
        self.assertEqual(
            completed_powershell.returncode,
            0,
            completed_powershell.stderr.decode("utf-8", "replace"),
        )
        self.assertEqual(completed_powershell.stdout.strip(), b"{}")
        assert_no_markers(
            self,
            completed_powershell.stdout + completed_powershell.stderr,
            ("SECRET_POWERSHELL_OUTPUT",),
        )
        pairs_after_powershell = list(read_hook_spool(spool))
        self.assertEqual(len(pairs_after_powershell), 1)
        first_id, first_event = pairs_after_powershell[0]
        self.assertRegex(first_id, r"hook-[0-9]{20}-[0-9a-f]{32}")
        self.assertEqual(first_id + ".json", next(spool.glob("*.json")).name)
        self.assertEqual(first_event, normalize_hook(first_payload))
        self.assertEqual(snapshot_tree(staged), staged_before)

        # Direct execution of the installed script path from an unrelated cwd
        # and without PYTHONPATH must also work and normalize via codex_events.
        second_payload = valid_native(
            "SubagentStart", prompt="SECRET_SECOND_PROMPT_MARKER"
        )
        second_run = run_receiver_script(
            spool,
            second_payload,
            script=staged_script,
            cwd=self.elsewhere,
        )
        self.assertEqual(
            second_run.returncode,
            0,
            second_run.stderr.decode("utf-8", "replace"),
        )
        self.assertEqual(second_run.stdout, b"{}\n")
        self.assertEqual(second_run.stderr, b"")
        pairs = list(read_hook_spool(spool))
        self.assertEqual(len(pairs), 2)
        events_by_id = dict(pairs)
        self.assertEqual(len(events_by_id), 2)
        self.assertIn(first_id, events_by_id)
        self.assertEqual(events_by_id[first_id], normalize_hook(first_payload))
        self.assertEqual(
            sorted(event["kind"] for event in events_by_id.values()),
            ["PostToolUse", "SubagentStart"],
        )
        second_ids = [obs_id for obs_id, _ in pairs if obs_id != first_id]
        self.assertEqual(len(second_ids), 1)
        self.assertEqual(events_by_id[second_ids[0]], normalize_hook(second_payload))
        self.assertEqual(snapshot_tree(staged), staged_before)
        self.assertFalse(
            any(path.name == "__pycache__" for path in staged_parent.rglob("*"))
        )
        self.assertFalse(any(path.name == ".codex" for path in staged_parent.rglob("*")))
        for path in spool.iterdir():
            raw = path.read_bytes()
            assert_no_markers(
                self,
                raw,
                SECRET_MARKERS + ("SECRET_POWERSHELL_OUTPUT", "SECRET_SECOND_PROMPT_MARKER"),
            )
        self.assertFalse(
            any(path.name.endswith(".tmp") for path in spool.iterdir())
        )

    @unittest.skipUnless(
        os.name == "nt" and POWERSHELL is not None,
        "Windows PowerShell is required for the low-integrity commandWindows test",
    )
    def test_low_integrity_windows_command_windows_spools_with_special_paths(
        self,
    ) -> None:
        # Codex 0.179.0 runs Windows hook commands at Low mandatory integrity.
        # Recreate that boundary without Codex: lower only the launcher child's
        # token, then execute the generated commandWindows through PowerShell.
        staged_parent = self.root / "low 'hooks' ü 空间"
        staged = staged_parent / "dart-core"
        staged.mkdir(parents=True)
        shutil.copytree(
            CHECKOUT_ROOT / "dart_core",
            staged / "dart_core",
            ignore=shutil.ignore_patterns("__pycache__", "*.pyc", "*.pyo"),
        )
        spool = staged_parent / "run 'low' ü 空间" / "spool"
        config_file = staged_parent / "reviewed 'low' ü" / "hooks.json"
        snippet = "\n".join(
            [
                "import json, sys",
                "from pathlib import Path",
                "from dart_core.codex_hooks import write_hook_config",
                "cfg = write_hook_config(Path(sys.argv[1]), Path(sys.argv[2]), python_executable=Path(sys.executable))",
                "print(json.dumps(cfg['hooks']['PostToolUse'][0]['hooks'][0]['commandWindows']))",
            ]
        )
        generated = subprocess.run(
            [
                sys.executable,
                "-B",
                "-c",
                snippet,
                str(spool),
                str(config_file),
            ],
            cwd=str(staged),
            env=clean_env(),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=30,
        )
        self.assertEqual(
            generated.returncode,
            0,
            generated.stderr.decode("utf-8", "replace"),
        )
        command_windows = json.loads(generated.stdout.decode("ascii").strip())
        self.assertIn("空间", command_windows)
        self.assertIn("''low''", command_windows)

        launcher = self.root / "low_integrity_launcher.py"
        launcher.write_text(LOW_INTEGRITY_LAUNCHER, encoding="utf-8")
        payload = valid_native(
            "PostToolUse", tool_response="SECRET_LOW_INTEGRITY_OUTPUT"
        )
        completed = subprocess.run(
            [
                sys.executable,
                "-B",
                str(launcher),
                POWERSHELL,
                command_windows,
            ],
            input=json.dumps(payload).encode("utf-8"),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            cwd=str(self.elsewhere),
            env=clean_env(),
            timeout=60,
        )
        self.assertEqual(
            completed.returncode,
            0,
            completed.stderr.decode("utf-8", "replace"),
        )
        self.assertEqual(completed.stdout.strip(), b"{}")
        self.assertNotIn(b"SECRET_LOW_INTEGRITY_OUTPUT", completed.stdout + completed.stderr)
        pairs = list(read_hook_spool(spool))
        self.assertEqual(len(pairs), 1)
        observation_id, event = pairs[0]
        self.assertRegex(observation_id, r"hook-[0-9]{20}-[0-9a-f]{32}")
        self.assertEqual(event, normalize_hook(payload))
        frame = (spool / f"{observation_id}.json").read_bytes()
        self.assertNotIn(b"SECRET_LOW_INTEGRITY_OUTPUT", frame)
        self.assertFalse(any(path.name.endswith(".tmp") for path in spool.iterdir()))

    def test_receiver_subprocess_privacy_allowlist_and_stdout_contract(self) -> None:
        spool, _ = self.make_spool(name="privacy-spool")
        payload = valid_native("SubagentStart")
        completed = run_receiver_script(
            spool, payload, cwd=self.elsewhere
        )
        self.assertEqual(completed.returncode, 0)
        self.assertEqual(completed.stdout, b"{}\n")
        self.assertEqual(completed.stderr, b"")
        pairs = list(read_hook_spool(spool))
        self.assertEqual(len(pairs), 1)
        observation_id, event = pairs[0]
        self.assertRegex(observation_id, r"hook-[0-9]{20}-[0-9a-f]{32}")
        self.assertEqual(event, normalize_hook(payload))
        self.assertEqual(
            event,
            {
                "kind": "SubagentStart",
                "session_id": "sess-1",
                "turn_id": "turn-1",
                "tool_use_id": "toolu-1",
                "agent_id": "agent-1",
                "agent_type": "explorer",
                "parent_tool_use_id": "toolu-parent",
                "parent_agent_id": "agent-parent",
            },
        )
        self.assertEqual(list(spool.iterdir()), [spool / f"{observation_id}.json"])
        frame_bytes = (spool / f"{observation_id}.json").read_bytes()
        assert_no_markers(self, frame_bytes, SECRET_MARKERS)
        assert_no_markers(self, completed.stdout + completed.stderr, SECRET_MARKERS)
        snapshot = snapshot_tree(spool)

        limit = getattr(codex_hooks, "_MAX_HOOK_INPUT_BYTES", 1_048_576)
        invalid_inputs: list[tuple[str, bytes]] = [
            ("empty", b""),
            ("not-json", b"not json SECRET_BAD_JSON_MARKER"),
            ("array", b"[]"),
            ("string", json.dumps("SECRET_STRING_MARKER").encode("utf-8")),
            (
                "duplicate-key",
                b'{"hook_event_name":"Stop","session_id":"sess-1","session_id":"sess-2"}',
            ),
            ("invalid-utf8", b"\xff\xfe\x00SECRET_BYTES_MARKER"),
            (
                "unknown-hook",
                json.dumps(
                    {"hook_event_name": "FutureHook", "session_id": "sess-1"}
                ).encode("utf-8"),
            ),
            (
                "overflow",
                b'{"hook_event_name":"Stop","session_id":"sess-1","prompt":"'
                + b"A" * (limit + 64)
                + b'"}',
            ),
        ]
        for label, body in invalid_inputs:
            with self.subTest(label=label):
                result = run_receiver_script(spool, body, cwd=self.elsewhere)
                self.assertEqual(result.returncode, 0)
                self.assertEqual(result.stdout, b"{}\n")
                self.assertEqual(result.stderr, b"")
                assert_no_markers(
                    self,
                    result.stdout + result.stderr,
                    SECRET_MARKERS + ("SECRET_BAD_JSON_MARKER", "SECRET_STRING_MARKER", "SECRET_BYTES_MARKER"),
                )
                self.assertEqual(list(read_hook_spool(spool)), pairs)
                self.assertEqual(snapshot_tree(spool), snapshot)

        # A missing spool is never created by the receiver; it fails closed.
        missing_spool = self.root / "missing-spool"
        result = run_receiver_script(missing_spool, payload, cwd=self.elsewhere)
        self.assertEqual(result.returncode, 0)
        self.assertEqual(result.stdout, b"{}\n")
        self.assertEqual(result.stderr, b"")
        self.assertFalse(missing_spool.exists())

        # Wrong CLI arity/subcommand is a harmless no-op too.
        wrong_args = subprocess.run(
            [sys.executable, "-B", str(SCRIPT_PATH), str(spool)],
            input=json.dumps(payload).encode("utf-8"),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            cwd=str(self.elsewhere),
            env=clean_env(),
            timeout=30,
        )
        self.assertEqual(wrong_args.returncode, 0)
        self.assertEqual(wrong_args.stdout, b"{}\n")
        self.assertEqual(wrong_args.stderr, b"")
        self.assertEqual(snapshot_tree(spool), snapshot)

        # `python -m dart_core.codex_hooks receive <spool>` is supported as an
        # alternative entry point when the package is importable.
        module_payload = valid_native(
            "Stop", last_assistant_message="SECRET_MODULE_MARKER"
        )
        module_run = subprocess.run(
            [
                sys.executable,
                "-B",
                "-m",
                "dart_core.codex_hooks",
                "receive",
                str(spool),
            ],
            input=json.dumps(module_payload).encode("utf-8"),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            cwd=str(CHECKOUT_ROOT),
            env=clean_env(),
            timeout=30,
        )
        self.assertEqual(
            module_run.returncode,
            0,
            module_run.stderr.decode("utf-8", "replace"),
        )
        self.assertEqual(module_run.stdout, b"{}\n")
        self.assertEqual(module_run.stderr, b"")
        all_pairs = list(read_hook_spool(spool))
        self.assertEqual(len(all_pairs), 2)
        self.assertEqual(all_pairs[0], pairs[0])
        self.assertEqual(all_pairs[1][1], normalize_hook(module_payload))
        assert_no_markers(
            self, json.dumps(all_pairs), SECRET_MARKERS + ("SECRET_MODULE_MARKER",)
        )

        # Model-request hooks are allowlisted: bounded request metadata and
        # PostModelRequest status/token usage (including cache_write) survive
        # the receiver and the strict spool reader, while raw prompt, error
        # and model content are still dropped.
        model_cases: list[tuple[str, dict[str, object], dict[str, object]]] = [
            (
                "PreModelRequest",
                valid_model_native(
                    "PreModelRequest",
                    "foreground_compaction",
                    request_id="req-pre-1",
                    thread_id="thr-1",
                    attempt_number=2,
                    # Status and token usage are PostModelRequest-only metadata.
                    status="completed",
                    token_usage={"input_tokens": 1, "cache_write_input_tokens": 2},
                    response_id="SECRET_RESPONSE_MARKER",
                    model="SECRET_MODEL_MARKER",
                ),
                {
                    "kind": "PreModelRequest",
                    "session_id": "sess-1",
                    "turn_id": "turn-1",
                    "tool_use_id": "toolu-1",
                    "agent_id": "agent-1",
                    "agent_type": "explorer",
                    "parent_tool_use_id": "toolu-parent",
                    "parent_agent_id": "agent-parent",
                    "request_id": "req-pre-1",
                    "thread_id": "thr-1",
                    "attempt_number": 2,
                    "sampling_kind": "foreground_compaction",
                },
            ),
            (
                "PostModelRequest",
                valid_model_native(
                    "PostModelRequest",
                    "background_compaction",
                    request_id="req-post-1",
                    thread_id="thr-1",
                    attempt_number=3,
                    status="completed",
                    token_usage={
                        "input_tokens": 120,
                        "cached_input_tokens": 40,
                        "cache_write_input_tokens": 8,
                        "output_tokens": 30,
                        "reasoning_output_tokens": 12,
                        "total_tokens": 150,
                        "secret_tokens": 999,
                    },
                    response_id="SECRET_RESPONSE_MARKER",
                    model="SECRET_MODEL_MARKER",
                ),
                {
                    "kind": "PostModelRequest",
                    "session_id": "sess-1",
                    "turn_id": "turn-1",
                    "tool_use_id": "toolu-1",
                    "agent_id": "agent-1",
                    "agent_type": "explorer",
                    "parent_tool_use_id": "toolu-parent",
                    "parent_agent_id": "agent-parent",
                    "request_id": "req-post-1",
                    "thread_id": "thr-1",
                    "attempt_number": 3,
                    "sampling_kind": "background_compaction",
                    "status": "completed",
                    "token_usage": {
                        "input_tokens": 120,
                        "cached_input_tokens": 40,
                        "output_tokens": 30,
                        "reasoning_output_tokens": 12,
                        "total_tokens": 150,
                        "cache_write_input_tokens": 8,
                    },
                },
            ),
        ]
        known_events = dict(all_pairs)
        for label, model_payload, expected_event in model_cases:
            with self.subTest(model=label):
                self.assertEqual(normalize_hook(model_payload), expected_event)
                self.assertEqual(
                    codex_hooks._canonical_normalized_hook(expected_event),
                    expected_event,
                )
                model_run = run_receiver_script(
                    spool, model_payload, cwd=self.elsewhere
                )
                self.assertEqual(model_run.returncode, 0)
                self.assertEqual(model_run.stdout, b"{}\n")
                self.assertEqual(model_run.stderr, b"")
                new_pairs = [
                    pair
                    for pair in read_hook_spool(spool)
                    if pair[0] not in known_events
                ]
                self.assertEqual(len(new_pairs), 1)
                observation_id, readback = new_pairs[0]
                known_events[observation_id] = readback
                self.assertRegex(observation_id, r"hook-[0-9]{20}-[0-9a-f]{32}")
                self.assertEqual(readback, expected_event)
                self.assertEqual(
                    readback["sampling_kind"], expected_event["sampling_kind"]
                )
                frame = (spool / f"{observation_id}.json").read_bytes()
                assert_no_markers(
                    self,
                    frame + model_run.stdout + model_run.stderr,
                    SECRET_MARKERS
                    + ("SECRET_RESPONSE_MARKER", "SECRET_MODEL_MARKER", "secret_tokens"),
                )
        readback_models = {
            event["kind"]: event
            for event in known_events.values()
            if event["kind"] in {"PreModelRequest", "PostModelRequest"}
        }
        self.assertEqual(
            readback_models["PreModelRequest"]["sampling_kind"],
            "foreground_compaction",
        )
        self.assertEqual(
            readback_models["PostModelRequest"]["token_usage"][
                "cache_write_input_tokens"
            ],
            8,
        )
        self.assertEqual(
            readback_models["PostModelRequest"]["status"], "completed"
        )
        # Raw prompt/error or non-allowlisted model metadata is not canonical.
        for forged in (
            {
                "kind": "PreModelRequest",
                "session_id": "sess-1",
                "prompt": "SECRET_PROMPT_MARKER",
            },
            {
                "kind": "PreModelRequest",
                "session_id": "sess-1",
                "error": "SECRET_ERROR_MARKER",
            },
            {"kind": "PostModelRequest", "status": "canceled"},
            {"kind": "PreModelRequest", "sampling_kind": "future_sampling"},
            {"kind": "PreModelRequest", "attempt_number": True},
            {
                "kind": "PostModelRequest",
                "token_usage": {"input_tokens": 1, "raw_tokens": 2},
            },
            {"kind": "FutureHook", "session_id": "sess-1"},
        ):
            with self.subTest(forged=forged["kind"]):
                self.assertIsNone(codex_hooks._canonical_normalized_hook(forged))

    # ------------------------------------------------------------------
    # Strict spool reader, bad-file tolerance and stable identity
    # ------------------------------------------------------------------
    def test_read_hook_spool_ignores_bad_files_without_deleting_or_repairing(self) -> None:
        spool, _ = self.make_spool(name="strict-spool")
        valid_one = valid_native("SessionStart", prompt="SECRET_VALID_ONE")
        valid_two = valid_native("Stop", last_assistant_message="SECRET_VALID_TWO")
        for payload in (valid_one, valid_two):
            result = run_receiver_script(spool, payload, cwd=self.elsewhere)
            self.assertEqual(result.returncode, 0)
            self.assertEqual(result.stdout, b"{}\n")
        expected_pairs = list(read_hook_spool(spool))
        self.assertEqual(len(expected_pairs), 2)

        def frame_id(number: int) -> str:
            return f"hook-{number:020d}-" + f"{number:032x}"

        def write_frame(number: int, content: bytes) -> Path:
            path = spool / f"{frame_id(number)}.json"
            path.write_bytes(content)
            return path

        def encoded_frame(number: int, event: object, **extra: object) -> bytes:
            frame: dict[str, object] = {
                "version": 1,
                "observation_id": frame_id(number),
                "event": event,
            }
            frame.update(extra)
            return json.dumps(frame, separators=(",", ":")).encode("utf-8")

        bad_files: list[Path] = []
        bad_files.append(
            write_frame(
                1,
                b'{"version":1,"observation_id":"' + frame_id(1).encode("ascii") + b'","event":{broken SECRET_BAD_FRAME_JSON',
            )
        )
        bad_files.append(write_frame(2, encoded_frame(2, {"kind": "Stop"}, prompt="SECRET_EXTRA_TOP_MARKER")))
        mismatched = json.loads(encoded_frame(3, {"kind": "Stop"}).decode("utf-8"))
        mismatched["observation_id"] = frame_id(4)
        bad_files.append(write_frame(3, json.dumps(mismatched).encode("utf-8")))
        bad_files.append(
            write_frame(
                4,
                encoded_frame(4, {"kind": "Stop", "prompt": "SECRET_EVENT_FIELD_MARKER"}),
            )
        )
        # PreModelRequest/PostModelRequest themselves are canonical now; only
        # non-allowlisted fields or invalid model metadata make a frame bad.
        bad_files.append(
            write_frame(
                5,
                encoded_frame(
                    5,
                    {
                        "kind": "PreModelRequest",
                        "session_id": "sess-1",
                        "error": "SECRET_EVENT_FIELD_MARKER",
                    },
                ),
            )
        )
        bad_files.append(
            write_frame(
                16,
                encoded_frame(16, {"kind": "FutureHook", "session_id": "sess-1"}),
            )
        )
        bad_files.append(
            write_frame(
                17,
                encoded_frame(
                    17,
                    {
                        "kind": "PreModelRequest",
                        "session_id": "sess-1",
                        "sampling_kind": "future_sampling",
                    },
                ),
            )
        )
        bad_files.append(
            write_frame(
                18,
                encoded_frame(
                    18,
                    {
                        "kind": "PostModelRequest",
                        "session_id": "sess-1",
                        "token_usage": {"input_tokens": 1, "raw_tokens": 2},
                    },
                ),
            )
        )
        oversized = encoded_frame(6, {"kind": "Stop"})
        oversized = oversized[:-1] + b',"pad":"' + b"x" * (getattr(codex_hooks, "_MAX_FRAME_BYTES", 16_384) + 64) + b'"}'
        bad_files.append(write_frame(6, oversized))
        bad_files.append(write_frame(7, b""))
        wrong_version = json.loads(encoded_frame(8, {"kind": "Stop"}).decode("utf-8"))
        wrong_version["version"] = 2
        bad_files.append(write_frame(8, json.dumps(wrong_version).encode("utf-8")))
        bool_version = json.loads(encoded_frame(9, {"kind": "Stop"}).decode("utf-8"))
        bool_version["version"] = True
        bad_files.append(write_frame(9, json.dumps(bool_version).encode("utf-8")))
        bad_files.append(
            write_frame(
                10,
                json.dumps(valid_native("Stop", prompt="SECRET_NATIVE_FRAME_MARKER")).encode("utf-8"),
            )
        )
        bad_files.append(
            write_frame(
                11,
                b'{"version":1,"version":1,"observation_id":"'
                + frame_id(11).encode("ascii")
                + b'","event":{"kind":"Stop"}}',
            )
        )
        bad_files.append(write_frame(12, encoded_frame(12, {"kind": "Stop", "session_id": True})))
        bad_files.append(
            write_frame(13, encoded_frame(13, {"kind": "Stop"}, observation_id_extra="SECRET"))
        )
        bad_files.append(spool / "junk.json")
        bad_files[-1].write_bytes(b"SECRET_JUNK_FILE")
        bad_files.append(spool / "hook-not-valid.json")
        bad_files[-1].write_bytes(b'{"version":1,"observation_id":"hook-not-valid","event":{"kind":"Stop"}}')
        bad_files.append(spool / ".pending-hook-leftover.tmp")
        bad_files[-1].write_bytes(b'{"partial": "SECRET_TEMP_FILE"')
        frame_directory = spool / f"{frame_id(14)}.json"
        frame_directory.mkdir()
        bad_files.append(frame_directory)
        bad_files.append(spool / "unrelated-directory")
        bad_files[-1].mkdir()
        bad_files[-1].joinpath("nested").write_bytes(b"SECRET_NESTED")

        linked_frame: Path | None = None
        try:
            linked_frame = spool / f"{frame_id(15)}.json"
            os.symlink(
                spool / f"{expected_pairs[0][0]}.json",
                linked_frame,
            )
        except (OSError, NotImplementedError):
            linked_frame = None

        snapshot_before = snapshot_tree(spool)
        first_read = list(read_hook_spool(spool))
        second_read = list(read_hook_spool(spool))
        self.assertEqual(first_read, expected_pairs)
        self.assertEqual(second_read, expected_pairs)
        self.assertEqual(snapshot_tree(spool), snapshot_before)
        for path in bad_files:
            self.assertTrue(os.path.lexists(path))
        if linked_frame is not None:
            self.assertTrue(os.path.lexists(linked_frame))
        serialized = json.dumps(first_read)
        for marker in (
            "SECRET_BAD_FRAME_JSON",
            "SECRET_EXTRA_TOP_MARKER",
            "SECRET_EVENT_FIELD_MARKER",
            "SECRET_NATIVE_FRAME_MARKER",
            "SECRET_JUNK_FILE",
            "SECRET_TEMP_FILE",
            "SECRET_NESTED",
        ):
            self.assertNotIn(marker, serialized)

        # Invalid spool arguments raise immediately; empty real spool is valid.
        with self.assertRaises(ValueError):
            read_hook_spool(spool / "junk.json")
        with self.assertRaises(ValueError):
            read_hook_spool(self.root / "missing-spool-argument")
        with self.assertRaises(ValueError):
            read_hook_spool(spool / "hook-not-valid.json")
        empty = self.root / "empty-spool"
        empty.mkdir()
        self.assertEqual(list(read_hook_spool(empty)), [])
        with self.assertRaises(ValueError):
            receive_hook(self.root / "missing-spool-argument", json.dumps(valid_native("Stop")))

    def test_receiver_duplicate_deliveries_keep_stable_distinct_identities(self) -> None:
        spool, _ = self.make_spool(name="duplicate-spool")
        payload = valid_native("PostToolUse", prompt="SECRET_DUPLICATE_PROMPT")
        for _ in range(2):
            result = run_receiver_script(spool, payload, cwd=self.elsewhere)
            self.assertEqual(result.returncode, 0)
            self.assertEqual(result.stdout, b"{}\n")
            self.assertEqual(result.stderr, b"")
        pairs = list(read_hook_spool(spool))
        self.assertEqual(len(pairs), 2)
        ids = [obs_id for obs_id, _ in pairs]
        self.assertEqual(len(set(ids)), 2)
        for obs_id, event in pairs:
            self.assertRegex(obs_id, r"hook-[0-9]{20}-[0-9a-f]{32}")
            self.assertEqual(event, normalize_hook(payload))
            self.assertTrue((spool / f"{obs_id}.json").is_file())
        self.assertEqual(
            sorted(ids), [path.stem for path in sorted(spool.glob("hook-*.json"))]
        )
        self.assertEqual(list(read_hook_spool(spool)), pairs)
        for path in spool.iterdir():
            assert_no_markers(
                self, path.read_bytes(), ("SECRET_DUPLICATE_PROMPT",) + SECRET_MARKERS
            )

        # Direct Python API: identical payloads are also separate frames with
        # stable ids, while invalid input returns None without creating a file.
        snapshot = snapshot_tree(spool)
        direct_id = receive_hook(spool, json.dumps(payload).encode("utf-8"))
        self.assertIsNotNone(direct_id)
        self.assertNotIn(direct_id, ids)
        self.assertRegex(direct_id, r"hook-[0-9]{20}-[0-9a-f]{32}")
        after_direct = list(read_hook_spool(spool))
        self.assertEqual(len(after_direct), 3)
        self.assertEqual(dict(after_direct)[direct_id], normalize_hook(payload))
        self.assertIsNone(receive_hook(spool, b"not-json SECRET_INVALID_DIRECT"))
        self.assertIsNone(receive_hook(spool, b""))
        self.assertEqual(
            [item for item in after_direct if item[0] in ids], pairs
        )
        self.assertEqual(len(list(read_hook_spool(spool))), 3)
        self.assertNotEqual(snapshot_tree(spool), snapshot)
        self.assertFalse(any(path.name.endswith(".tmp") for path in spool.iterdir()))


if __name__ == "__main__":
    unittest.main()
