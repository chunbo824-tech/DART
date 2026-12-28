"""Local terminal UI for an E frozen review batch.

The UI displays all review items on one screen and accepts numbered multi-select
input (for example ``1,2=approve 3=reject``).  It never manufactures identity:
every selected item is sent to the injected host signer, and the resulting claim
is then checked by the separately injected host verifier inside
``submit_review_batch``.

The command-line wrapper uses a small Store-only runtime facade.  Viewing a
batch uses a read-only SQLite connection; deciding/freezing does not construct
``LocalRuntime`` and therefore does not close its dispatch gate as a side
effect of opening the UI.
"""

from __future__ import annotations

import argparse
import copy
import json
import sys
import time
import uuid
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any

from . import e_review as E
from .store import Store

__all__ = [
    "render_review_batch",
    "parse_review_selection",
    "run_e_review_terminal",
]

_DECISION_ALIASES = {
    "approve": "approve",
    "approved": "approve",
    "批准": "approve",
    "同意": "approve",
    "reject": "reject",
    "rejected": "reject",
    "拒绝": "reject",
    "驳回": "reject",
    "abstain": "abstain",
    "skip": "abstain",
    "弃权": "abstain",
    "跳过": "abstain",
}


def _short_digest(value: Any, length: int = 12) -> str:
    text = str(value or "")
    return text[:length] if text else "-"


def render_review_batch(runtime: Any, batch_id: str) -> str:
    """Render one batch as a numbered, same-screen review list."""

    view = E.get_review_batch(runtime, batch_id)
    lines = [
        f"E审核批次 {view.get('batch_id')} | 项目 {view.get('project_id')} | 状态 {view.get('status')}",
        f"冻结摘要 {view.get('freeze_digest')} | 账本 {view.get('ledger_id')}",
        "",
    ]
    items = view.get("items_view", [])
    if not items:
        lines.append("（无可决定项；仍请检查下方任务缺口。）")
    for item in items:
        item_id = str(item.get("item_id"))
        kind = str(item.get("kind"))
        label = item.get("title") or item.get("rule_id") or ""
        if kind == "clause":
            label = f"{item.get('task_id')}:{item.get('rule_id')}"
        elif kind == "overall":
            label = f"{item.get('task_id')} 整体验收"
        elif kind == "opening":
            label = f"{item.get('task_id')} 开工授权"
        current = "当前" if item.get("current") else "已变化"
        decision = item.get("decision")
        if isinstance(decision, Mapping):
            status = str(decision.get("status"))
            reason = decision.get("reason")
            detail = f"{status}" + (f" ({reason})" if reason else "")
            if decision.get("authorization_id"):
                detail += f" auth={decision.get('authorization_id')}"
            if decision.get("acceptance_id"):
                detail += f" acceptance={decision.get('acceptance_id')}"
            if decision.get("approval_id"):
                detail += f" approval={decision.get('approval_id')}"
        elif str(item_id) in (view.get("pending") or {}):
            status = "pending"
            detail = "已认证，等待续办"
        else:
            status = "undecided"
            detail = "未决定"
        gaps = list(item.get("gaps") or [])
        gap_text = "; ".join(gaps) if gaps else "无"
        stale = "; ".join(item.get("stale_reasons") or []) or "无"
        lines.append(
            f"[{int(item.get('number', item_id)):>2}] {kind:<7} {label:<28} | "
            f"{detail} | {current} | 缺口: {gap_text} | 变化: {stale}"
        )
        if kind == "opening":
            proposed = item.get("proposed") or {}
            lines.append(
                f"     范围={json.dumps(proposed.get('scope'), ensure_ascii=False, sort_keys=True)}"
                f" 次数={proposed.get('max_starts', 1)} 到期={proposed.get('expires_at')}"
                f" 同轮额度自动续接={'允许' if proposed.get('allow_quota_resume') is True else '禁止'}"
            )
        snapshot = item.get("snapshot") or {}
        spec = snapshot.get("spec_version") or {}
        lines.append(
            "     "
            f"spec={_short_digest(spec.get('spec_digest'))} "
            f"gen={snapshot.get('candidate_generation')} "
            f"artifact={_short_digest(snapshot.get('artifacts_digest'))} "
            f"report={_short_digest((snapshot.get('verification') or {}).get('digest'))}"
        )
    cards = view.get("task_cards") or []
    if cards:
        lines.append("")
        lines.append("任务状态:")
        for card in cards:
            gaps = card.get("gaps") or []
            lines.append(
                f"- {card.get('task_id')}: {card.get('status')} | "
                f"候选代次 {card.get('candidate_generation')} | "
                f"整体={card.get('overall_status')} | "
                f"缺口: {'; '.join(gaps) if gaps else '无'}"
            )
    if view.get("pending_count"):
        lines.append("")
        lines.append(f"待续办 {view.get('pending_count')} 项：可直接输入 r 按已认证收据续办。")
    return "\n".join(lines)


def parse_review_selection(text: str) -> dict[str, str]:
    """Parse numbered multi-select input into ``item_id -> decision``.

    Accepted form: ``1,2=approve 3=reject`` (commas, semicolons or whitespace
    between groups).  Chinese decision words and ``abstain``/``skip`` are
    accepted.  Invalid tokens raise :class:`EReviewError`.
    """

    if not isinstance(text, str):
        raise E.EReviewError("selection must be text", reason="selection_invalid")
    cleaned = text.strip().replace("，", ",").replace("；", ";")
    if not cleaned:
        return {}
    result: dict[str, str] = {}
    for token in cleaned.replace(";", " ").split():
        if "=" not in token:
            raise E.EReviewError(
                "use numbered selections such as 1,2=approve 3=reject",
                reason="selection_syntax",
            )
        numbers, raw_decision = token.split("=", 1)
        decision_word = raw_decision.strip().lower()
        decision = _DECISION_ALIASES.get(decision_word)
        if decision is None:
            raise E.EReviewError(
                f"unknown decision {raw_decision!r}", reason="decision_invalid"
            )
        if decision == "abstain":
            continue
        for raw_number in numbers.split(","):
            number = raw_number.strip()
            if not number.isdigit() or int(number) < 1:
                raise E.EReviewError(
                    f"invalid review item number {raw_number!r}", reason="item_number_invalid"
                )
            item_id = str(int(number))
            if item_id in result:
                raise E.EReviewError(
                    f"review item {item_id} selected more than once", reason="selection_duplicate"
                )
            result[item_id] = decision
    return result


def run_e_review_terminal(
    runtime: Any,
    batch_id: str,
    *,
    host_authorize: Callable[[dict[str, Any]], Mapping[str, Any]] | None = None,
    input_fn: Callable[[str], str] = input,
    output_fn: Callable[[str], None] = print,
) -> dict[str, Any]:
    """Run a small same-screen terminal review loop.

    ``host_authorize`` receives the unsigned canonical item claim and must add
    host-side proof; it is never trusted by itself.  The separately installed
    host verifier still checks every signed claim at submission.  Pending
    items left by an interrupted submission are resumed from their committed
    host-authenticated intent without re-prompting for a decision.
    """

    view = E.get_review_batch(runtime, batch_id)
    if view.get("pending_count"):
        output_fn("发现已认证但未处理的审核项，按收据继续。")
        view = E.resume_review_batch(runtime, batch_id)
    signer = host_authorize if host_authorize is not None else getattr(runtime, "_e_host_signer", None)
    while True:
        view = E.get_review_batch(runtime, batch_id)
        output_fn(render_review_batch(runtime, batch_id))
        try:
            answer = input_fn("选择（例：1,2=approve 3=reject；r=续办；q=退出）：")
        except EOFError:
            answer = "q"
        command = str(answer or "").strip().lower()
        if command in {"q", "quit", "exit", ""}:
            return E.get_review_batch(runtime, batch_id)
        if command in {"r", "resume"}:
            if not view.get("pending_count"):
                output_fn("没有待续办项。")
                continue
            resumed = E.resume_review_batch(runtime, batch_id)
            output_fn(f"续办完成，剩余待处理 {resumed.get('pending_count', 0)} 项。")
            continue
        try:
            selections = parse_review_selection(str(answer or ""))
        except E.EReviewError as exc:
            output_fn(f"输入被拒绝：{exc.reason}: {exc}")
            continue
        if not selections:
            continue
        by_id = {str(item.get("item_id")): item for item in view.get("items_view", [])}
        unknown = sorted(set(selections).difference(by_id))
        if unknown:
            output_fn("未知编号：" + ", ".join(unknown))
            continue
        decided = [item_id for item_id in selections if by_id[item_id].get("decision")]
        if decided:
            output_fn("这些项已决定，不能重复：" + ", ".join(decided))
            continue
        if not callable(signer):
            output_fn("宿主签名器未注入，无法提交。")
            continue
        claims: dict[str, Mapping[str, Any]] = {}
        try:
            for item_id, decision in selections.items():
                draft = E.make_e_batch_decision_claim(runtime, batch_id, item_id, decision)
                signed = signer(copy.deepcopy(draft))
                if not isinstance(signed, Mapping):
                    raise E.EReviewError(
                        "host signer must return a claim mapping", reason="host_signer_result_invalid"
                    )
                claims[item_id] = signed
            key = f"e-review-ui:{batch_id}:{uuid.uuid4().hex}"
            result = E.submit_review_batch(
                runtime,
                key=key,
                batch_id=batch_id,
                selections=selections,
                host_claims=claims,
            )
        except E.EReviewError as exc:
            output_fn(f"提交被拒绝：{exc.reason}: {exc}")
            continue
        output_fn(
            "本批已写入逐项收据："
            + ", ".join(
                f"{item_id}={result.get('decisions', {}).get(item_id, {}).get('status')}"
                for item_id in selections
            )
        )


class _StoreReviewRuntime:
    """Minimal runtime facade for CLI review actions without LocalRuntime.

    It intentionally does not construct RuntimeBase: opening LocalRuntime closes
    the dispatch gate as a safety hold.  A review UI must not cause that side
    effect merely by being opened.  All writes still go through Store.transact
    with the same event/receipt machinery.
    """

    def __init__(self, store: Store, clock: Callable[[], float] = time.time) -> None:
        self.store = store
        self._clock = clock

    def clock(self) -> float:
        return float(self._clock())

    def get(self, table: str, row_id: str) -> dict[str, Any] | None:
        return self.store.get(table, row_id)

    def items(self, table: str) -> list[dict[str, Any]]:
        return self.store.items(table)

    def _transact(self, key: str, request: dict[str, Any], decide: Any, **kwargs: Any) -> Any:
        return self.store.transact(key, request, decide, **kwargs)


def _load_callable(spec: str) -> Callable[..., Any]:
    """Refuse arbitrary CLI imports that could manufacture host proof."""

    raise SystemExit(
        "arbitrary CLI host verifier/signer imports are disabled; "
        "a trusted host must inject them in-process with controlled_pilot=True"
    )


def _print_batch_id(batch_view: Mapping[str, Any]) -> None:
    print(batch_view.get("batch_id"))


def _cli(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="DART E local review terminal UI")
    sub = parser.add_subparsers(dest="command", required=True)

    show = sub.add_parser("show", help="render a frozen review batch read-only")
    show.add_argument("--db", required=True)
    show.add_argument("--batch-id", required=True)

    freeze = sub.add_parser("freeze", help="freeze a review batch")
    freeze.add_argument("--db", required=True)
    freeze.add_argument("--project-id", required=True)
    freeze.add_argument("--task-id", action="append", default=None)
    freeze.add_argument("--batch-id", default=None)
    freeze.add_argument("--opening-terms-json", default="{}")
    freeze.add_argument("--no-opening", action="store_true")
    freeze.add_argument("--no-clauses", action="store_true")
    freeze.add_argument("--no-overall", action="store_true")

    run = sub.add_parser("run", help="interactive numbered multi-select review")
    run.add_argument("--db", required=True)
    run.add_argument("--batch-id", required=True)

    args = parser.parse_args(argv)
    if args.command == "show":
        store = Store(args.db, read_only=True)
        try:
            print(render_review_batch(_StoreReviewRuntime(store), args.batch_id))
        finally:
            store.close()
        return 0
    if args.command == "freeze":
        opening_terms = json.loads(args.opening_terms_json)
        store = Store(args.db)
        try:
            runtime = _StoreReviewRuntime(store)
            batch_id = args.batch_id or ("ebatch_" + uuid.uuid4().hex[:16])
            result = E.freeze_review_batch(
                runtime,
                key="e-cli-freeze:" + uuid.uuid4().hex,
                project_id=args.project_id,
                task_ids=args.task_id,
                include_opening=not args.no_opening,
                include_clauses=not args.no_clauses,
                include_overall=not args.no_overall,
                opening_terms=opening_terms,
                batch_id=batch_id,
            )
            print(render_review_batch(runtime, result["batch_id"]))
            print("BATCH_ID=" + result["batch_id"])
        finally:
            store.close()
        return 0
    if args.command == "run":
        print(
            "E terminal run requires a host verifier/signer injected in-process "
            "for a controlled pilot; CLI imports are disabled",
            file=sys.stderr,
        )
        return 2
    return 2


if __name__ == "__main__":
    raise SystemExit(_cli(sys.argv[1:]))
