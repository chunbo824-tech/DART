"""Phase D wake hints. Only the live ledger may authorize a handoff."""
from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
import hashlib
import json
import math
import os
from pathlib import Path
import re
import subprocess
import sys
import time


def _seconds(value):
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError("UTC seconds required")
    if not math.isfinite(value) or not 0 <= value < 253402300799:
        raise ValueError("UTC timestamp out of range")
    return value


def delay_ms(due_at, now):
    """One bounded timer segment. Always rescan after a callback."""
    seconds = Decimal(str(_seconds(due_at))) - Decimal(str(_seconds(now)))
    return min(2_147_483_647, max(0, math.ceil(seconds * 1000)))


@dataclass(frozen=True)
class Wake:
    handoff_id: str
    due_at: float
    reason: str = "recheck"

    def __post_init__(self):
        if not isinstance(self.handoff_id, str) or not self.handoff_id.strip():
            raise ValueError("missing handoff id")
        _seconds(self.due_at)

    @property
    def key(self):
        # No source text, account, path, or prompt is passed to the scheduler.
        # A takeover's due_at is "now" on each scan. Do not mint a new
        # schedule on every clock tick. Preserve the stable incident prefix
        # so an expired lease callback can find its successor after restart.
        marker = "takeover" if self.reason == "takeover" else float(self.due_at)
        data = json.dumps([self.reason, marker], separators=(",", ":"))
        return (hashlib.sha256(self.handoff_id.encode()).hexdigest()[:32] +
                hashlib.sha256(data.encode()).hexdigest()[:32])


def scan(runtime, *, external_only=False):
    from .d_handoff import pending_wakes
    rows = [Wake(row["handoff_id"], row["due_at"], row.get("reason", "recheck"))
            for row in pending_wakes(runtime)
            if not external_only or row.get("scheduler_execution") is None]
    if len({row.handoff_id for row in rows}) != len(rows):
        raise ValueError("ambiguous pending handoff")
    return sorted(rows, key=lambda row: (row.due_at, row.key))


def on_wake(runtime, key, recheck, *, clock=time.time):
    """Reopen runtime before calling. recheck must acquire a fenced lease."""
    if not isinstance(key, str) or not re.fullmatch("[0-9a-f]{64}", key):
        raise ValueError("invalid wake key")
    row = next((item for item in scan(runtime, external_only=True) if item.key[:32] == key[:32]), None)
    if row is None:
        return {"status": "stale_or_revoked"}
    now = _seconds(clock())
    if row.key != key and row.due_at > now:
        return {"status": "stale_or_revoked"}
    if now < row.due_at:
        return {"status": "early", "delay_ms": delay_ms(row.due_at, now)}
    return {"status": "rechecked", "delay_seconds": now - row.due_at,
            "result": recheck(runtime, row.handoff_id)}


def reconcile(runtime, scheduler, recheck, *, clock=time.time):
    """Run at startup, after changes and on timer callbacks. One pass only."""
    rows = scan(runtime, external_only=True)
    outcomes = []
    for row in rows:
        if row.due_at <= _seconds(clock()):
            outcomes.append(on_wake(runtime, row.key, recheck, clock=clock))
    sync_hints(runtime, scheduler)
    return outcomes


def sync_hints(runtime, scheduler):
    """Register replacements before retiring obsolete hints."""
    live = scan(runtime, external_only=True)
    desired = {row.key for row in live}
    for row in live:
        scheduler.arm(row)
    for key in scheduler.keys() - desired:
        scheduler.cancel(key)


class WakeCoordinator:
    """One authorized runtime/adapter pair; the host supplies trusted observations."""

    def __init__(self, runtime, scheduler, *, owner, quota_probe, adapter=None):
        if not isinstance(owner, str) or not owner.strip() or not callable(quota_probe):
            raise ValueError("wake owner and quota probe required")
        if adapter is not None and adapter.runtime is not runtime:
            raise ValueError("adapter must use the same runtime")
        self.runtime = runtime
        self.scheduler = scheduler
        self.owner = owner
        self.quota_probe = quota_probe
        self.adapter = adapter

    def _process(self, runtime, handoff_id):
        from .d_handoff import process_due_wake
        report = process_due_wake(runtime, handoff_id, owner=self.owner,
                                  quota_probe=self.quota_probe)
        if self.adapter is not None and not report["errors"]:
            ready = any(r.handoff_id == handoff_id and r.reason == "takeover"
                        for r in scan(runtime, external_only=True))
            if ready:
                report["host_result"] = self.adapter.drive(handoff_id)
        return report

    def callback(self, key):
        try:
            return on_wake(self.runtime, key, self._process, clock=self.runtime.clock)
        finally:
            sync_hints(self.runtime, self.scheduler)

    def startup(self):
        return reconcile(self.runtime, self.scheduler, self._process, clock=self.runtime.clock)

    def run(self, changed, stopping):
        serve(self.runtime, self.scheduler, self._process, changed, stopping,
              clock=self.runtime.clock)


def serve(runtime, scheduler, recheck, changed, stopping, *, clock=time.time,
          rescan_ms=60000):
    """A host-side loop. Stop leaves OS hints intact. Revoke in DART first.

    changed and stopping are threading.Events. On shutdown set stopping and
    signal changed. After a notification or suspend always read the ledger
    again. Never infer authorization from a timer or an earlier scan.
    """
    if type(rescan_ms) is not int or not 1000 <= rescan_ms <= 2_147_483_647:
        raise ValueError("invalid rescan interval")
    while not stopping.is_set():
        changed.clear()
        reconcile(runtime, scheduler, recheck, clock=clock)
        rows = scan(runtime, external_only=True)
        ms = min(rescan_ms, delay_ms(rows[0].due_at, clock())) if rows else rescan_ms
        if not stopping.is_set():
            changed.wait(max(1, ms / 1000))


# No templated PowerShell source. Read only a JSON document on standard input.
_TASK = r"""
$ErrorActionPreference='Stop'
$p = [Console]::In.ReadToEnd() | ConvertFrom-Json
$svc = New-Object -ComObject Schedule.Service
$svc.Connect()
$folder = $svc.GetFolder('\')
$owner = 'DART active recheck ' + $p.prefix
$tasks = @($folder.GetTasks(1) | Where-Object {
  $_.Name.StartsWith($p.prefix) -and $_.Definition.RegistrationInfo.Description -eq $owner
})
if ($p.op -eq 'list') {
  ConvertTo-Json -InputObject @($tasks | ForEach-Object { $_.Name.Substring($p.prefix.Length) }) -Compress
  exit
}
$name = $p.prefix + $p.key
$found = @($tasks | Where-Object { $_.Name -eq $name })
if ($p.op -eq 'cancel') {
  if ($found.Count) { $folder.DeleteTask($name, 0) }
  'true'
  exit
}
if ($found.Count) {
  $old = $found[0].Definition
  if ($old.Actions.Count -ne 1 -or $old.Actions.Item(1).Path -ne $p.exe -or
      $old.Actions.Item(1).Arguments -ne $p.args -or !$found[0].Enabled -or
      $old.Principal.RunLevel -ne 0 -or $old.Principal.LogonType -ne 3) { throw 'wake definition mismatch' }
  'false'
  exit
}
$t = $svc.NewTask(0)
$t.RegistrationInfo.Description = $owner
$t.Principal.LogonType = 3
$t.Principal.RunLevel = 0
$t.Settings.DisallowStartIfOnBatteries = $false
$t.Settings.StopIfGoingOnBatteries = $false
$t.Settings.Hidden = $true
$t.Settings.StartWhenAvailable = $true
$t.Settings.ExecutionTimeLimit = 'PT3M'
$t.Settings.MultipleInstances = 2
$trigger = $t.Triggers.Create(1)
$trigger.StartBoundary = [DateTimeOffset]::FromUnixTimeSeconds([long]$p.due).UtcDateTime.ToString("yyyy-MM-ddTHH:mm:ss'Z'")
$trigger.Repetition.Interval='PT5M'
$trigger.Repetition.Duration='P1D'
$trigger.EndBoundary = [DateTimeOffset]::FromUnixTimeSeconds([long]$p.due + 86400).UtcDateTime.ToString("yyyy-MM-ddTHH:mm:ss'Z'")
$t.Settings.DeleteExpiredTaskAfter='PT5M'
$a=$t.Actions.Create(0)
$a.Path=$p.exe
$a.Arguments=$p.args
$a.WorkingDirectory=$p.cwd
$null=$folder.RegisterTaskDefinition($name,$t,2,$null,$null,3)
'true'
"""


class WindowsScheduler:
    """Trusted local Python runner, per deployment. Never supplied by an event."""

    def __init__(self, runner, *, namespace):
        self.runner = Path(runner).resolve(strict=True)
        if not self.runner.is_file() or self.runner.suffix.lower() != ".py" or not namespace:
            raise ValueError("trusted runner and namespace required")
        identity = json.dumps([namespace, str(self.runner), sys.executable])
        self.prefix = "DART-D-" + hashlib.sha256(identity.encode()).hexdigest()[:20] + "-"

    def _call(self, op, key="", due=0):
        if os.name != "nt":
            raise OSError("Windows Task Scheduler required")
        if op not in ("list", "arm", "cancel") or (op != "list" and not re.fullmatch("[a-f0-9]{64}", key)):
            raise ValueError("invalid scheduler request")
        payload = dict(op=op, prefix=self.prefix, key=key, due=due, exe=sys.executable,
                       args=subprocess.list2cmdline(["-I", "-B", str(self.runner), "--wake", key]),
                       cwd=str(self.runner.parent))
        ps = Path(os.environ["SystemRoot"]) / "System32/WindowsPowerShell/v1.0/powershell.exe"
        result = subprocess.run([str(ps), "-NoProfile", "-NonInteractive", "-Command", _TASK],
                                input=json.dumps(payload).encode("ascii"), capture_output=True,
                                check=True, timeout=30, creationflags=subprocess.CREATE_NO_WINDOW)
        return json.loads(result.stdout)

    def arm(self, row):
        return self._call("arm", row.key, math.ceil(row.due_at))

    def keys(self):
        return set(self._call("list"))

    def cancel(self, key):
        return self._call("cancel", key)
