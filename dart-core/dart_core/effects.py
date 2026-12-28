"""Shared, pure DART Effect retry gate (P1 v0.5, section 8.3).

``retry_decision`` answers exactly one question: may the runtime issue a
*new* DispatchAuthorization for this Effect now?  It is a pure function: it
does no I/O, reads no clock, mutates nothing, and never consumes or issues an
authorization.  The runtime and Store remain responsible for stable
operation_key/params_digest binding, one fresh authorization per dispatch,
re-checking the gate at claim time, enforcing timeout/pause/cancel, and
committing the decision, authorization and consumption in the same SQLite
transaction.

Input contract
--------------
``effect`` is a mapping with:

* ``outcome``: ``prepared`` | ``unknown`` | ``effective`` |
  ``known_ineffective``.  ``prepared`` means "never authorized".  The runtime
  must atomically record ``unknown`` with the first committed authorization
  (an authorization makes the operation potentially dispatched), so an Effect
  that has ever been authorized must never be presented as ``prepared``.
* ``old_cannot_apply``: bool.  Evidence that the old invocation can no longer
  take effect; only meaningful for ``known_ineffective``.
* ``dedupe_until``: float | None.  Expiry of the external same-key dedupe
  window.
* ``operation_key`` / ``params_digest``: non-empty strings.  Their stability
  across attempts and their match with the authorization are runtime duties;
  this module only validates presence and type.

``acceptance_deadline`` is the trusted adapter's guarantee of the latest
instant at which the external system can accept the (re)dispatched request.
It is ``None`` when no upper bound is known.

Decision, in priority order
---------------------------
1. ``effective`` -> ``confirmed_effective``.  Record only; never re-dispatch.
2. ``prepared`` (never authorized) -> ``allow``.
3. ``known_ineffective`` and ``old_cannot_apply is True`` -> ``allow``.
4. Any remaining non-effective outcome (``unknown``, or ``known_ineffective``
   without ``old_cannot_apply``) with a usable same-key dedupe window whose
   acceptance deadline has not yet passed -> ``allow``.  The outcome is not
   changed: ``allow`` is a gate result, not evidence of ineffectiveness.
5. Everything else -> ``reconcile``.

Dedupe window convention (conservative)
---------------------------------------
The window is usable only when ``dedupe_until``, ``now`` and
``acceptance_deadline`` are finite real numbers and
``now <= acceptance_deadline < dedupe_until``.  ``acceptance_deadline`` must
still be current or in the future: a deadline already before ``now`` is
evidence that this dispatch expired (acceptance may no longer occur through
it), so the gate conservatively reconciles instead of dispatching again.
The window has therefore not expired at decision time, and the latest
possible external acceptance lies strictly inside the window.
``dedupe_until`` is treated as an exclusive expiry instant: at
``now == dedupe_until`` the window is expired, and an acceptance exactly at
``dedupe_until`` is not proven covered.  A missing bound, a non-finite value
(NaN/infinity), an expired window or a past acceptance deadline never passes
the dedupe branch.  A deadline equal to ``now`` is still current and passes
when it lies strictly inside the window.  The deadline is never inferred from
local enqueue/dequeue time.

Malformed inputs raise ``TypeError``/``ValueError``.  Non-finite numeric time
values are structurally valid floats but are never usable as evidence.
Unknown extra keys in ``effect`` are ignored.
"""

from __future__ import annotations

import math
from collections.abc import Mapping
from typing import Any

CONFIRMED_EFFECTIVE = "confirmed_effective"
ALLOW = "allow"
RECONCILE = "reconcile"

__all__ = ["retry_decision", "CONFIRMED_EFFECTIVE", "ALLOW", "RECONCILE"]

_OUTCOMES = frozenset({"prepared", "unknown", "effective", "known_ineffective"})


def _require_time(value: Any, name: str, *, allow_none: bool = False) -> None:
    """Reject non-numeric time values; non-finite floats are judged later."""
    if value is None and allow_none:
        return
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        expected = "a real number or None" if allow_none else "a real number"
        raise TypeError(f"{name} must be {expected}")


def _finite(value: Any) -> bool:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return False
    if isinstance(value, int):
        return True
    return math.isfinite(value)


def _validate_effect(effect: Any) -> None:
    if not isinstance(effect, Mapping):
        raise TypeError("effect must be a mapping")

    outcome = effect.get("outcome")
    if not isinstance(outcome, str):
        raise TypeError("effect.outcome must be a string")
    if outcome not in _OUTCOMES:
        raise ValueError(f"unsupported effect.outcome: {outcome!r}")

    if not isinstance(effect.get("old_cannot_apply", False), bool):
        raise TypeError("effect.old_cannot_apply must be a bool")

    _require_time(effect.get("dedupe_until"), "effect.dedupe_until", allow_none=True)

    for field in ("operation_key", "params_digest"):
        value = effect.get(field)
        if not isinstance(value, str):
            raise TypeError(f"effect.{field} must be a non-empty string")
        if not value.strip():
            raise ValueError(f"effect.{field} must not be blank")


def _dedupe_allows(effect: Mapping[str, Any], now: Any, acceptance_deadline: Any) -> bool:
    until = effect.get("dedupe_until")
    if (
        acceptance_deadline is None
        or not _finite(until)
        or not _finite(now)
        or not _finite(acceptance_deadline)
    ):
        return False
    # `dedupe_until` is an exclusive expiry instant.  The deadline must still be
    # current (a past deadline is evidence this dispatch expired and must be
    # reconciled), and the latest possible external acceptance must be strictly
    # before expiry.
    return now <= acceptance_deadline < until


def retry_decision(
    effect: Mapping[str, Any],
    now: float,
    *,
    acceptance_deadline: float | None = None,
) -> str:
    """Return the section 8.3 gate result for ``effect`` at ``now``.

    Returns ``"confirmed_effective"`` (already effective: record only, never
    re-dispatch), ``"allow"`` (the gate permits issuing one new authorization)
    or ``"reconcile"`` (the gate is not passed; keep reconciliation and do not
    auto-retry).  See the module docstring for the branches and boundary rules.
    """
    _validate_effect(effect)
    _require_time(now, "now")
    _require_time(acceptance_deadline, "acceptance_deadline", allow_none=True)

    outcome = effect["outcome"]
    if outcome == "effective":
        return CONFIRMED_EFFECTIVE
    if outcome == "prepared":
        return ALLOW
    if outcome == "known_ineffective" and effect.get("old_cannot_apply", False):
        return ALLOW

    # `unknown`, or `known_ineffective` whose old invocation may still take
    # effect: only the same-key dedupe branch can pass.  The gate never
    # relabels the outcome effective or known_ineffective.
    if _dedupe_allows(effect, now, acceptance_deadline):
        return ALLOW
    return RECONCILE
