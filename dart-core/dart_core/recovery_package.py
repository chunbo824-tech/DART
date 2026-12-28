"""Read-only DART recovery package for a new session."""

from __future__ import annotations

import argparse
import json
import sqlite3
import sys

from .resume import resume_context
from .store import Store, StoreError


def recovery_package(runtime, project_id: str, *, task_id: str | None = None) -> dict:
    """Wrap the existing verified RESUME projection for transport to a host."""
    return {
        "schema": "dart.recovery-package",
        "version": 1,
        "context": resume_context(runtime, project_id, task_id=task_id),
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", required=True)
    parser.add_argument("--project-id", required=True)
    parser.add_argument("--task-id")
    args = parser.parse_args()

    try:
        with Store(args.database, read_only=True) as store:
            package = recovery_package(store, args.project_id, task_id=args.task_id)
    except (OSError, ValueError, sqlite3.Error, StoreError) as error:
        print(f"DART recovery unavailable ({type(error).__name__})", file=sys.stderr)
        return 1

    # ASCII JSON keeps stdout portable across Windows pipe encodings.
    print(json.dumps(package, ensure_ascii=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
