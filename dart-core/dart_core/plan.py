"""Validation and operator authorization for DART normalized plans.

The bundled ``plan.schema.json`` is the frozen P1 v0.5 Draft 2020-12 shape.
Schema validation proves shape only.  ``validate_plan`` adds the semantic
checks required by the contract (unique IDs, DAG integrity, references, and
workspace-contained Windows-safe relative paths) and returns a deep copy.

Plans never grant execution permission.  ``authorize_command`` compares a
declared command candidate with a separate, caller-owned trusted policy and
returns a review record; it never starts a process.
"""

from __future__ import annotations

import copy
import hashlib
import json
import os
import re
import shutil
from collections import deque
from collections.abc import Mapping
from functools import lru_cache
from pathlib import Path
from typing import Any

from jsonschema import Draft202012Validator
from jsonschema.exceptions import SchemaError, ValidationError

__all__ = ["authorize_command", "validate_plan"]

_SCHEMA_PATH = Path(__file__).with_name("plan.schema.json")
_DRAFT_2020_12 = "https://json-schema.org/draft/2020-12/schema"
_IDENTIFIER_RE = re.compile(r"[A-Za-z][A-Za-z0-9._-]{0,63}\Z")
_SHA256_RE = re.compile(r"[a-f0-9]{64}\Z")
_MAX_TIMEOUT_SECONDS = 2592000

# Names Win32 treats as devices even when an extension follows.  The
# superscript digits are the documented COM/LPT aliases.
_DEVICE_DIGITS = "123456789\u00b9\u00b2\u00b3"
_RESERVED_WINDOWS_NAMES = frozenset(
    {
        "CON",
        "PRN",
        "AUX",
        "NUL",
        "CONIN$",
        "CONOUT$",
        "CLOCK$",
        *(f"COM{digit}" for digit in _DEVICE_DIGITS),
        *(f"LPT{digit}" for digit in _DEVICE_DIGITS),
    }
)
_WINDOWS_FORBIDDEN_CHARS = frozenset('<>:"\\|?*')


@lru_cache(maxsize=1)
def _plan_validator() -> Draft202012Validator:
    """Load and self-check the bundled frozen schema once per process."""
    try:
        schema = json.loads(_SCHEMA_PATH.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise RuntimeError(f"cannot load bundled plan schema: {exc}") from exc
    if schema.get("$schema") != _DRAFT_2020_12:
        raise RuntimeError(
            "bundled plan schema does not declare JSON Schema Draft 2020-12"
        )
    try:
        Draft202012Validator.check_schema(schema)
    except SchemaError as exc:
        raise RuntimeError(f"bundled plan schema is invalid: {exc.message}") from exc
    return Draft202012Validator(schema)


def _require_identifier(value: Any, field: str) -> None:
    """Apply the schema identifier rule with an unambiguous whole-string match.

    Python's ``$`` also matches immediately before a trailing newline.  Using
    ``fullmatch`` keeps identifiers to the ASCII grammar promised by the
    frozen schema regardless of that regex-engine detail.
    """
    if not isinstance(value, str) or _IDENTIFIER_RE.fullmatch(value) is None:
        raise ValueError(f"{field} must match the DART identifier grammar")


def _workspace_root(workspace: Path) -> Path:
    """Return the canonical existing workspace directory."""
    try:
        root = Path(workspace).resolve(strict=True)
    except (TypeError, ValueError, OSError, RuntimeError) as exc:
        raise ValueError(
            f"workspace must be an existing directory path: {exc}"
        ) from None
    if not root.is_dir():
        raise ValueError(f"workspace is not a directory: {root}")
    return root


def _is_within(root: Path, target: Path) -> bool:
    root_text = os.path.normcase(os.fspath(root))
    target_text = os.path.normcase(os.fspath(target))
    try:
        return os.path.commonpath((root_text, target_text)) == root_text
    except ValueError:
        return False


def _lexical_segments(
    value: Any, field: str, *, allow_root: bool
) -> list[str]:
    """Validate a normalized workspace-relative path without touching disk."""
    if not isinstance(value, str) or not value:
        raise ValueError(f"{field} must be a non-empty relative path string")
    if allow_root and value == ".":
        return []
    if value.startswith("/") or "\\" in value or ":" in value:
        raise ValueError(
            f"{field} must be a normalized workspace-relative POSIX path: "
            f"{value!r}"
        )
    if any(ord(char) < 0x20 or ord(char) == 0x7F for char in value):
        raise ValueError(f"{field} contains a control character: {value!r}")

    segments = value.split("/")
    for segment in segments:
        if segment in ("", ".", ".."):
            raise ValueError(
                f"{field} contains an empty, '.' or '..' path segment: {value!r}"
            )
        # Win32 strips trailing dots/spaces from a component.  A path that
        # relies on that normalization can denote a different name than the
        # one written in the plan, so reject it rather than guess.
        if segment.endswith((" ", ".")):
            raise ValueError(
                f"{field} has a Windows-ambiguous trailing dot or space: "
                f"{value!r}"
            )
        if any(char in _WINDOWS_FORBIDDEN_CHARS for char in segment):
            raise ValueError(
                f"{field} contains a character Windows cannot safely use: "
                f"{value!r}"
            )
        device_stem = segment.split(".", 1)[0].rstrip(" ").upper()
        if device_stem in _RESERVED_WINDOWS_NAMES:
            raise ValueError(
                f"{field} uses a reserved Windows device name: {value!r}"
            )
    return segments


def _resolve_within(
    root: Path,
    value: Any,
    field: str,
    *,
    allow_root: bool = False,
) -> Path:
    segments = _lexical_segments(value, field, allow_root=allow_root)
    target = root.joinpath(*segments) if segments else root
    try:
        resolved = target.resolve(strict=False)
    except (OSError, RuntimeError, ValueError) as exc:
        raise ValueError(f"{field}: cannot resolve path {value!r}: {exc}") from None
    if not _is_within(root, resolved):
        raise ValueError(f"{field}: path {value!r} resolves outside the workspace")
    return resolved


def _validate_identifiers(plan: dict[str, Any]) -> None:
    _require_identifier(plan["project_id"], "project_id")
    for command_id in plan.get("allowed_commands", {}):
        _require_identifier(command_id, f"allowed_commands key {command_id!r}")
    for task_index, task in enumerate(plan["tasks"]):
        task_field = f"tasks[{task_index}]"
        _require_identifier(task["id"], f"{task_field}.id")
        for dep in task["depends_on"]:
            _require_identifier(dep, f"{task_field}.depends_on entry")
        for check_index, check in enumerate(task["acceptance"]):
            check_field = f"{task_field}.acceptance[{check_index}]"
            _require_identifier(check["id"], f"{check_field}.id")
            if check["type"] == "dependency_check":
                _require_identifier(check["task_id"], f"{check_field}.task_id")
            elif check["type"] == "command_check":
                _require_identifier(check["command_id"], f"{check_field}.command_id")


def _validate_semantics(plan: dict[str, Any], root: Path) -> None:
    _validate_identifiers(plan)
    tasks = plan["tasks"]
    allowed_commands = plan.get("allowed_commands", {})

    # Unique task IDs, and unique acceptance IDs within each task.
    task_by_id: dict[str, dict[str, Any]] = {}
    for task in tasks:
        task_id = task["id"]
        if task_id in task_by_id:
            raise ValueError(f"duplicate task id: {task_id!r}")
        task_by_id[task_id] = task

        acceptance_ids: set[str] = set()
        for check in task["acceptance"]:
            acceptance_id = check["id"]
            if acceptance_id in acceptance_ids:
                raise ValueError(
                    f"duplicate acceptance id {acceptance_id!r} in task "
                    f"{task_id!r}"
                )
            acceptance_ids.add(acceptance_id)

    # Dependency existence, self-dependency, then cycle detection via Kahn's
    # algorithm.  The schema has already made depends_on entries unique.
    dependents: dict[str, list[str]] = {task_id: [] for task_id in task_by_id}
    for task in tasks:
        task_id = task["id"]
        for dependency in task["depends_on"]:
            if dependency == task_id:
                raise ValueError(f"task {task_id!r} cannot depend on itself")
            if dependency not in task_by_id:
                raise ValueError(
                    f"task {task_id!r} depends on unknown task {dependency!r}"
                )
            dependents[dependency].append(task_id)

    indegree = {
        task_id: len(task_by_id[task_id]["depends_on"])
        for task_id in task_by_id
    }
    queue = deque(
        task_id for task_id in task_by_id if indegree[task_id] == 0
    )
    visited = 0
    while queue:
        task_id = queue.popleft()
        visited += 1
        for dependent in dependents[task_id]:
            indegree[dependent] -= 1
            if indegree[dependent] == 0:
                queue.append(dependent)
    if visited != len(task_by_id):
        cyclic = [task_id for task_id, degree in indegree.items() if degree > 0]
        raise ValueError(
            "task dependency cycle detected among: "
            + ", ".join(repr(task_id) for task_id in cyclic)
        )

    # Semantic references and every path/acceptance slot in the plan.
    for task in tasks:
        task_id = task["id"]
        declared_dependencies = set(task["depends_on"])

        for input_index, relative_path in enumerate(task["inputs"]):
            _resolve_within(
                root, relative_path, f"task {task_id!r} inputs[{input_index}]"
            )
        for output_index, relative_path in enumerate(task["outputs"]):
            _resolve_within(
                root, relative_path, f"task {task_id!r} outputs[{output_index}]"
            )

        for check in task["acceptance"]:
            check_type = check["type"]
            check_field = f"task {task_id!r} acceptance {check['id']!r}"
            if check_type == "dependency_check":
                dependency = check["task_id"]
                if dependency not in task_by_id:
                    raise ValueError(
                        f"{check_field} references unknown task {dependency!r}"
                    )
                if dependency == task_id:
                    raise ValueError(
                        f"{check_field} cannot reference its own task"
                    )
                if dependency not in declared_dependencies:
                    raise ValueError(
                        f"{check_field} references task {dependency!r}, which "
                        "is not declared in this task's depends_on"
                    )
            elif check_type == "command_check":
                command_id = check["command_id"]
                if command_id not in allowed_commands:
                    raise ValueError(
                        f"{check_field} references undeclared allowed command "
                        f"{command_id!r}"
                    )
            elif check_type in {"file_exists", "file_hash", "row_count"}:
                _resolve_within(root, check["path"], f"{check_field}.path")
            elif check_type == "json_schema":
                _resolve_within(root, check["path"], f"{check_field}.path")
                _resolve_within(root, check["schema"], f"{check_field}.schema")

    for command_id, candidate in allowed_commands.items():
        if "cwd" in candidate:
            _resolve_within(
                root,
                candidate["cwd"],
                f"allowed_commands[{command_id!r}].cwd",
                allow_root=True,
            )


def validate_plan(plan: dict[str, Any], workspace: Path) -> dict[str, Any]:
    """Validate a DART plan against the frozen schema and P2 semantics.

    Raises ``ValueError`` when the plan shape, identifiers, DAG, acceptance
    references, or paths are invalid.  A ``dependency_check`` must name a task
    declared in the same task's ``depends_on``; a ``command_check`` must name
    an entry in top-level ``allowed_commands``.  ``workspace`` must be an
    existing directory; it is canonicalized, and every path slot is resolved
    (following symlinks/junctions) and checked to remain inside it.

    On success, returns a deep copy of the validated plan.  Validation never
    executes anything and never imports trusted permissions from the plan.
    """
    if not isinstance(plan, dict):
        raise ValueError("plan must be a dict/JSON object")

    validator = _plan_validator()
    try:
        validator.validate(plan)
    except ValidationError as exc:
        raise ValueError(
            f"plan schema validation failed at {exc.json_path}: {exc.message}"
        ) from None
    except TypeError as exc:
        raise ValueError(f"plan schema validation failed: {exc}") from None

    root = _workspace_root(workspace)
    _validate_semantics(plan, root)
    return copy.deepcopy(plan)


def _valid_policy_argv(value: Any) -> bool:
    return (
        isinstance(value, list)
        and bool(value)
        and all(isinstance(item, str) and bool(item) for item in value)
    )


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    try:
        with path.open("rb") as stream:
            for chunk in iter(lambda: stream.read(1024 * 1024), b""):
                digest.update(chunk)
    except OSError as exc:
        raise ValueError(f"cannot read trusted executable {path}: {exc}") from None
    return digest.hexdigest()


def _argv0_is_executable(argv0: str, cwd: Path, executable: Path) -> bool:
    """Check that argv[0] names the trusted file without using it to execute.

    A path token is resolved relative to the approved cwd; a bare name is
    looked up through PATH (and cwd as a fallback) only for comparison.  The
    authorization record always returns and relies on the trusted policy's
    canonical executable path, never on this lookup.
    """
    try:
        if os.path.isabs(argv0):
            found = Path(argv0).resolve(strict=True)
        elif "/" in argv0 or "\\" in argv0:
            found = (cwd / Path(argv0)).resolve(strict=True)
        else:
            found_text = shutil.which(argv0)
            if found_text is None:
                found_text = shutil.which(argv0, path=os.fspath(cwd))
            if found_text is None:
                return False
            found = Path(found_text).resolve(strict=True)
    except (OSError, RuntimeError, ValueError):
        return False
    return os.path.normcase(os.fspath(found)) == os.path.normcase(
        os.fspath(executable)
    )


def authorize_command(
    plan: dict[str, Any],
    command_id: str,
    workspace: Path,
    trusted_commands: Mapping[str, Any],
) -> dict[str, Any]:
    """Return reviewed command parameters if a trusted policy approves them.

    ``trusted_commands`` is a caller-owned mapping keyed by ``command_id``.
    Each policy entry has this shape::

        {
            "executable": "<absolute path to the executable file>",
            "argv": ["<full argv[0]>", "..."],  # exactly the plan's argv
            "cwd": "." | "<normalized relative workspace directory>",
            "sha256": "<lowercase hex SHA-256 of the executable's bytes>",
            "timeout_seconds": 30,  # optional; see below
        }

    The plan's argv, its effective cwd (omitted cwd means ``"."``), and its
    executable are all bound to the trusted policy: policy ``argv`` must equal
    the plan's full argv, policy ``cwd`` must equal the plan's effective cwd,
    policy ``executable`` must be an absolute file whose SHA-256 matches, and
    ``argv[0]`` must name/resolve to that same canonical executable.  If the
    policy supplies ``timeout_seconds`` (1..2592000), a plan timeout must equal
    it (or may be omitted and inherit it); otherwise the plan timeout is kept.

    Returns a new dict with ``command_id``, canonical absolute ``executable``,
    ``argv``, canonical absolute ``cwd``, the verified ``sha256``, and
    ``timeout_seconds`` (an int or None).  Execution code must launch the
    returned ``executable``/``cwd`` rather than re-resolving ``argv[0]``.

    Any validation failure, missing policy, or mismatch raises ``ValueError``.
    No process is started, no plan/policy object is mutated, and a valid plan
    by itself can never supply or imply authorization.
    """
    validated_plan = validate_plan(plan, workspace)
    root = _workspace_root(workspace)

    if not isinstance(command_id, str):
        raise ValueError("command_id must be a string")
    declared_commands = validated_plan.get("allowed_commands", {})
    if command_id not in declared_commands:
        raise ValueError(
            f"command_id {command_id!r} is not declared in plan.allowed_commands"
        )
    candidate = declared_commands[command_id]

    if not isinstance(trusted_commands, Mapping):
        raise ValueError(
            "trusted_commands must be an operator-owned mapping keyed by command_id"
        )
    if command_id not in trusted_commands:
        raise ValueError(
            f"command_id {command_id!r} has no trusted operator authorization policy"
        )
    policy = trusted_commands[command_id]
    if not isinstance(policy, Mapping):
        raise ValueError(
            f"trusted policy for command_id {command_id!r} must be a mapping"
        )

    policy_argv = policy.get("argv")
    if not _valid_policy_argv(policy_argv):
        raise ValueError(
            "trusted policy argv must be a non-empty list of non-empty strings"
        )
    if policy_argv != candidate["argv"]:
        raise ValueError(
            "plan command argv does not exactly match the trusted policy"
        )

    plan_cwd = candidate.get("cwd", ".")
    policy_cwd = policy.get("cwd")
    if not isinstance(policy_cwd, str):
        raise ValueError("trusted policy cwd must be a relative workspace path")
    if policy_cwd != plan_cwd:
        raise ValueError("plan command cwd does not match the trusted policy")
    cwd_path = _resolve_within(
        root,
        plan_cwd,
        f"allowed_commands[{command_id!r}].cwd",
        allow_root=True,
    )
    if not cwd_path.is_dir():
        raise ValueError(
            f"approved command cwd is not an existing directory: {cwd_path}"
        )

    raw_executable = policy.get("executable")
    try:
        executable_input = Path(raw_executable)
    except (TypeError, ValueError) as exc:
        raise ValueError(
            "trusted policy executable must be an absolute file path"
        ) from exc
    if not isinstance(raw_executable, (str, os.PathLike)):
        raise ValueError("trusted policy executable must be an absolute file path")
    if not executable_input.is_absolute():
        raise ValueError("trusted policy executable must be an absolute file path")
    try:
        executable = executable_input.resolve(strict=True)
    except (OSError, RuntimeError, ValueError) as exc:
        raise ValueError(
            f"trusted policy executable cannot be resolved: {exc}"
        ) from None
    if not executable.is_file():
        raise ValueError(
            f"trusted policy executable is not a regular file: {executable}"
        )

    expected_digest = policy.get("sha256")
    if (
        not isinstance(expected_digest, str)
        or _SHA256_RE.fullmatch(expected_digest) is None
    ):
        raise ValueError(
            "trusted policy sha256 must be 64 lowercase hexadecimal characters"
        )
    actual_digest = _sha256_file(executable)
    if actual_digest != expected_digest:
        raise ValueError(
            "executable content digest does not match the trusted policy"
        )

    if not _argv0_is_executable(policy_argv[0], cwd_path, executable):
        raise ValueError(
            "plan argv[0] does not name the executable approved by trusted policy"
        )

    plan_timeout = candidate.get("timeout_seconds")
    if "timeout_seconds" in policy:
        policy_timeout = policy["timeout_seconds"]
        if (
            isinstance(policy_timeout, bool)
            or not isinstance(policy_timeout, int)
            or not 1 <= policy_timeout <= _MAX_TIMEOUT_SECONDS
        ):
            raise ValueError(
                "trusted policy timeout_seconds must be an integer from 1 to "
                f"{_MAX_TIMEOUT_SECONDS}"
            )
        if plan_timeout is not None and plan_timeout != policy_timeout:
            raise ValueError(
                "plan command timeout_seconds does not match the trusted policy"
            )
        timeout_seconds: int | None = policy_timeout
    else:
        timeout_seconds = plan_timeout

    return {
        "command_id": command_id,
        "executable": os.fspath(executable),
        "argv": list(policy_argv),
        "cwd": os.fspath(cwd_path),
        "sha256": actual_digest,
        "timeout_seconds": timeout_seconds,
    }
