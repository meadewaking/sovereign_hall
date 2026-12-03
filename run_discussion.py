#!/usr/bin/env python3
"""
🏛️ Sovereign Hall - 无限 Token 焚化炉
功能：持续自动研究，预设议题池 + 多路并发 + 结构化存储
用法：直接运行此脚本（Ctrl+C 停止）
"""

import asyncio
import argparse
import contextlib
import fcntl
import os
import signal
import sys
import sqlite3
import json
import re
import time
from pathlib import Path
from datetime import datetime, timedelta
from typing import Any, Awaitable, Callable, List, Dict, Optional
import logging
from logging.handlers import RotatingFileHandler

project_root = Path(__file__).parent
sys.path.insert(0, str(project_root.parent))

# 配置日志系统
from sovereign_hall.core import DATA_DIR as runtime_data_dir
log_dir = runtime_data_dir / "logs"
log_dir.mkdir(parents=True, exist_ok=True)

# 日志文件：按日期命名 + 轮转
log_file = log_dir / f"sovereign_hall_{datetime.now().strftime('%Y%m%d')}.log"

# 配置根 logger
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] %(name)s: %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S',
    handlers=[
        RotatingFileHandler(
            log_file,
            maxBytes=10*1024*1024,  # 10MB
            backupCount=5,
            encoding='utf-8'
        ),
        logging.StreamHandler(sys.stdout)
    ]
)
logging.getLogger("httpx").setLevel(logging.WARNING)

logger = logging.getLogger("sovereign_hall")
from sovereign_hall.utils import (
    format_cost_breakdown,
    format_token,
    format_token_breakdown,
)
from sovereign_hall.services.heuristic_policy import (
    apply_heuristic_risk_cap,
    format_heuristic_prompt_context,
    load_latest_heuristic_context,
    recent_prediction_observation_count,
)
from sovereign_hall.domain.common.ids import new_id
from sovereign_hall.domain.portfolio.instruments import is_etf_ticker
from sovereign_hall.services.runtime_execution_policy import (
    format_runtime_execution_policy,
    sanitize_account_policy_memory,
    unconfigured_account_gate_claims,
)

# 延迟导入Agent避免循环引用
Agent = None
def _get_agent():
    global Agent
    if Agent is None:
        from sovereign_hall.agents.agent import Agent
    return Agent


def _normalize_expected_days(value, context: str) -> int:
    from sovereign_hall.services.decision_tracker import DecisionRecorder

    return DecisionRecorder.normalize_expected_days(value, context)


def _safe_parse_json(text: str, default=None):
    from sovereign_hall.utils import safe_parse_json

    return safe_parse_json(text, default)


def _is_literal_empty_stage2_response(text: str) -> bool:
    """Return true only when the model answer itself is an empty JSON array."""
    stripped = str(text or "").strip()
    fenced = re.fullmatch(
        r"```(?:json)?\s*(\[\s*\])\s*```",
        stripped,
        flags=re.IGNORECASE | re.DOTALL,
    )
    if fenced:
        stripped = fenced.group(1)
    return bool(re.fullmatch(r"\[\s*\]", stripped, flags=re.DOTALL))


def extract_stage2_proposal_array(text: str) -> tuple[List[Dict[str, Any]], str]:
    """Recover a proposal array embedded after verbose model reasoning.

    Some reasoning models ignore ``JSON only`` and prepend numbered analysis.
    The generic parser then greedily starts at an earlier ``[1]`` marker and
    discards an otherwise valid proposal array.  Scan JSON boundaries with the
    standard decoder and accept only dictionaries carrying a ticker; never
    synthesize a proposal from prose.
    """
    if not text or not isinstance(text, str):
        return [], "empty"

    saw_empty_array = False
    direct = _safe_parse_json(text, None)
    if isinstance(direct, list):
        proposals = [item for item in direct if isinstance(item, dict) and item.get("ticker")]
        if proposals:
            return proposals, "generic_parser"
        saw_empty_array = True
        if _is_literal_empty_stage2_response(text):
            return [], "explicit_empty"

    decoder = json.JSONDecoder()
    object_candidates: List[Dict[str, Any]] = []
    seen_objects = set()
    for index, char in enumerate(text):
        if char not in "[{":
            continue
        try:
            value, _ = decoder.raw_decode(text[index:])
        except json.JSONDecodeError:
            continue
        if isinstance(value, list):
            proposals = [item for item in value if isinstance(item, dict) and item.get("ticker")]
            if proposals:
                return proposals, "embedded_array"
            if not value:
                saw_empty_array = True
        elif isinstance(value, dict) and value.get("ticker"):
            identity = json.dumps(value, ensure_ascii=False, sort_keys=True, default=str)
            if identity not in seen_objects:
                seen_objects.add(identity)
                object_candidates.append(value)

    if object_candidates:
        return object_candidates, "embedded_objects"
    if saw_empty_array and re.search(
        r"(?<!\d)(?:[013568]\d{5})(?:\.(?:SH|SZ|BJ))?(?!\d)",
        text,
        flags=re.IGNORECASE,
    ):
        # A trailing ``[]`` must not erase an evidence-bearing candidate in the
        # model's own prose.  Mark it ambiguous so stage 2 gets one bounded,
        # evidence-preserving format repair pass.  The repair prompt may still
        # return [] and is forbidden from introducing a new ticker or fact.
        return [], "ambiguous_empty_with_candidate_text"
    return [], "unparsed"


STAGE2_TICKER_RE = re.compile(
    r"(?<!\d)(?:"
    r"(?:000|001|002|003|300|301)\d{3}|"
    r"(?:600|601|603|605|688)\d{3}|"
    r"(?:159|510|512|513|515|516|517|518|520|560|561|562|563|588)\d{3}"
    r")(?:\.(?:SH|SZ))?(?!\d)",
    flags=re.IGNORECASE,
)


def extract_stage2_candidate_windows(
    text: str,
    *,
    radius: int = 600,
    limit: int = 8,
) -> List[Dict[str, str]]:
    """Return auditable prose windows around tickers already present.

    These windows are diagnostic inputs for a bounded adjudication pass.  They
    are deliberately not converted into proposals: a ticker mention alone is
    not evidence and must never become a simulated-trade candidate.
    """
    source = str(text or "")
    ranked_windows: List[tuple[int, int, Dict[str, str]]] = []
    seen = set()
    for match in STAGE2_TICKER_RE.finditer(source):
        ticker = match.group(0).split(".", 1)[0].upper()
        if ticker in seen:
            continue
        seen.add(ticker)
        start = max(0, match.start() - max(0, int(radius)))
        end = min(len(source), match.end() + max(0, int(radius)))
        excerpt = source[start:end].strip()
        nearby = source[
            max(0, match.start() - 100):min(len(source), match.end() + 100)
        ]
        priority = 0
        # Reasoning answers often enumerate high-price individual companies
        # before comparing an executable ETF.  A first-N cut silently dropped
        # those later ETF candidates even though the model and source material
        # both named them.  Ranking changes only which already-mentioned
        # windows receive the bounded audit; it never creates a ticker or
        # bypasses evidence, committee, quote, or execution gates.
        if re.search(r"ETF|交易型开放式指数基金|场内基金", nearby, re.IGNORECASE):
            priority += 8
        if re.search(
            r"\b(?:long|short)\b|多头|空头|做多|做空|推荐|投资提案",
            excerpt,
            re.IGNORECASE,
        ):
            priority += 4
        if re.search(r"\d+(?:\.\d+)?%|同比|环比|亿元|订单|现金流", excerpt):
            priority += 2
        ranked_windows.append((priority, match.start(), {
            "ticker": ticker,
            "excerpt": excerpt,
        }))
    ranked_windows.sort(key=lambda item: (-item[0], item[1], item[2]["ticker"]))
    return [
        item[2]
        for item in ranked_windows[:max(0, int(limit))]
    ]


def select_stage2_candidate_source_excerpts(
    doc_contents: List[str],
    candidate_tickers: List[str],
    *,
    limit: int = 12,
) -> tuple[List[str], Dict[str, int]]:
    """Select source excerpts with fair, auditable candidate coverage.

    The old global first-12 slice could be consumed by documents for the first
    company, leaving later candidates with no source text in the adjudication
    prompt.  This selector takes one matching source per candidate before a
    second pass.  It only returns existing excerpts that literally contain the
    ticker and reports coverage for durable stage diagnostics.
    """
    ordered_tickers = list(dict.fromkeys(
        str(ticker or "").split(".", 1)[0].upper()
        for ticker in candidate_tickers
        if str(ticker or "").strip()
    ))
    matches = {
        ticker: [item for item in doc_contents if ticker in item]
        for ticker in ordered_tickers
    }
    coverage = {ticker: len(items) for ticker, items in matches.items()}
    selected: List[str] = []
    selected_values = set()
    depth = 0
    bounded_limit = max(0, int(limit))
    while len(selected) < bounded_limit:
        added = False
        for ticker in ordered_tickers:
            ticker_matches = matches[ticker]
            if depth >= len(ticker_matches):
                continue
            item = ticker_matches[depth]
            if item not in selected_values:
                selected.append(item)
                selected_values.add(item)
                added = True
                if len(selected) >= bounded_limit:
                    break
        if not added:
            break
        depth += 1
    return selected, coverage


def format_stage2_diagnostic_context(rows: List[Dict[str, Any]]) -> str:
    """Turn recent stage-2 failures into falsifiable next-round memory."""
    if not rows:
        return ""
    lines = [
        "【最近阶段2结构化失败/恢复记忆】",
        "以下是管线审计记录，不是当前市场事实；只能在本轮新资料独立支持时重提标的。",
    ]
    for row in rows[:5]:
        tickers = row.get("detected_tickers") or []
        if isinstance(tickers, str):
            try:
                tickers = json.loads(tickers)
            except (TypeError, ValueError, json.JSONDecodeError):
                tickers = [tickers]
        repair_modes = row.get("repair_modes") or []
        if isinstance(repair_modes, str):
            try:
                repair_modes = json.loads(repair_modes)
            except (TypeError, ValueError, json.JSONDecodeError):
                repair_modes = [repair_modes]
        diagnostic_reason = STAGE2_TICKER_RE.sub(
            "<durable_candidate>",
            str(row.get("reason") or ""),
        )
        lines.append(
            f"- {row.get('created_at') or 'unknown'} status={row.get('status') or 'unknown'} "
            f"parse={row.get('parse_mode') or 'unknown'} "
            f"repair={','.join(str(item) for item in repair_modes) or 'none'} "
            f"candidate_code_count={len(tickers)}；"
            f"{diagnostic_reason[:300]}"
        )
    lines.append(
        "历史候选代码只保留在durable审计中，不在提示里回灌；本轮只能从新资料"
        "独立发现ticker。证据不足则保持[]，不得把这段审计记忆当作推荐。"
    )
    return "\n".join(lines)


from sovereign_hall.services.evidence_time import document_time_audit, format_document_time, build_evidence_context


def stage2_document_evidence_score(doc: Any) -> float:
    """Rank existing documents for concrete, auditable proposal extraction."""
    title = str(getattr(doc, "title", "") or "")
    content = str(getattr(doc, "content", "") or "")
    text = f"{title}\n{content}"
    score = min(len(content), 1200) / 1200.0
    ticker_count = len({match.group(0).split(".", 1)[0] for match in STAGE2_TICKER_RE.finditer(text)})
    score += min(ticker_count, 3) * 4.0
    if re.search(r"\d+(?:\.\d+)?%|同比|环比|亿元|订单|毛利率|净利润|现金流", text):
        score += 2.0
    if re.search(r"公告|财报|年报|季报|业绩预告|机构调研|中标|集采", text):
        score += 2.0
    if re.search(r"telegram|full animation|免费下载|钓鱼链接|配资", text, flags=re.IGNORECASE):
        score -= 8.0
    return score


def rank_stage2_documents(docs: list) -> list:
    """Stable evidence-first ordering; no document or candidate is invented."""
    return [
        doc
        for _, doc in sorted(
            enumerate(docs),
            key=lambda pair: (-stage2_document_evidence_score(pair[1]), pair[0]),
        )
    ]


def build_deployment_evidence_queries(docs: list, ticker_limit: int = 3) -> List[str]:
    """Derive follow-up queries only from ticker codes already present in sources."""
    ticker_scores: Dict[str, float] = {}
    ticker_order: Dict[str, int] = {}
    for doc_index, doc in enumerate(docs):
        text = (
            f"{getattr(doc, 'title', '') or ''}\n"
            f"{getattr(doc, 'content', '') or ''}"
        )
        for match in STAGE2_TICKER_RE.finditer(text):
            ticker = match.group(0).split(".", 1)[0]
            ticker_order.setdefault(ticker, doc_index)
            ticker_scores[ticker] = ticker_scores.get(ticker, 0.0) + stage2_document_evidence_score(doc)
    ranked = sorted(
        ticker_scores,
        key=lambda ticker: (-ticker_scores[ticker], ticker_order[ticker], ticker),
    )[:max(0, int(ticker_limit))]
    queries: List[str] = []
    for ticker in ranked:
        queries.extend([
            f"{ticker} 公告 财报 现金流",
            f"{ticker} 机构调研 订单 业绩",
        ])
    return queries


def merge_documents_prefer_richer(primary: list, additions: list) -> list:
    """Prefer the parsed original over a snippet, then use the longer body."""
    merged = list(primary)
    key_to_index: Dict[str, int] = {}
    for index, doc in enumerate(merged):
        key = getattr(doc, "url", "") or getattr(doc, "id", "") or getattr(doc, "doc_id", "")
        if key:
            key_to_index[key] = index
    for doc in additions:
        key = getattr(doc, "url", "") or getattr(doc, "id", "") or getattr(doc, "doc_id", "")
        if not key:
            continue
        existing_index = key_to_index.get(key)
        if existing_index is None:
            key_to_index[key] = len(merged)
            merged.append(doc)
            continue
        existing_content = str(getattr(merged[existing_index], "content", "") or "")
        new_content = str(getattr(doc, "content", "") or "")
        existing_original = bool((getattr(merged[existing_index], 'metadata', {}) or {}).get('original_format'))
        new_original = bool((getattr(doc, 'metadata', {}) or {}).get('original_format'))
        if (new_original, len(new_content)) > (existing_original, len(existing_content)):
            merged[existing_index] = doc
    return merged


def _numeric_stat(stats: Dict[str, Any], *keys: str) -> float:
    for key in keys:
        if key in stats:
            value = stats.get(key, 0)
            if isinstance(value, str):
                value = value.replace("$", "").replace(",", "")
            try:
                return float(value or 0)
            except (TypeError, ValueError):
                return 0.0
    return 0.0


def _llm_stats_delta(current: Dict[str, Any], previous: Dict[str, Any]) -> Dict[str, Any]:
    return {
        "total_tokens": max(0, int(_numeric_stat(current, "total_tokens") - _numeric_stat(previous, "total_tokens"))),
        "prompt_tokens": max(0, int(_numeric_stat(current, "prompt_tokens") - _numeric_stat(previous, "prompt_tokens"))),
        "completion_tokens": max(0, int(_numeric_stat(current, "completion_tokens") - _numeric_stat(previous, "completion_tokens"))),
        "unattributed_tokens": max(0, int(_numeric_stat(current, "unattributed_tokens") - _numeric_stat(previous, "unattributed_tokens"))),
        "total_requests": max(0, int(_numeric_stat(current, "total_requests") - _numeric_stat(previous, "total_requests"))),
        "total_cost": max(0.0, _numeric_stat(current, "total_cost", "total_cost_usd") - _numeric_stat(previous, "total_cost", "total_cost_usd")),
        "input_cost_usd": max(0.0, _numeric_stat(current, "input_cost_usd", "input_cost") - _numeric_stat(previous, "input_cost_usd", "input_cost")),
        "output_cost_usd": max(0.0, _numeric_stat(current, "output_cost_usd", "output_cost") - _numeric_stat(previous, "output_cost_usd", "output_cost")),
    }


def build_proposal_thesis(raw: Dict) -> str:
    """Preserve the model's full rationale and structured guardrails for storage."""
    thesis = str(raw.get("thesis") or "").strip()
    parts = [thesis] if thesis else []

    evidence = raw.get("evidence")
    if isinstance(evidence, list) and evidence:
        evidence_text = "；".join(str(item).strip() for item in evidence if str(item).strip())
        if evidence_text:
            parts.append(f"证据: {evidence_text}")

    reject_if = str(raw.get("reject_if") or "").strip()
    if reject_if:
        parts.append(f"否决条件: {reject_if}")

    return "\n".join(parts)


def normalize_stage2_evidence(value: Any) -> tuple[List[str], str]:
    """Validate the model's evidence container without coercing prose to chars.

    JSON model responses occasionally return ``evidence`` as one string even
    though the contract requires an array.  Iterating that string used to turn
    it into one-character "evidence" rows (for example ``金融周报`` became
    ``["金", "融", ...]``), allowing a malformed proposal into committee and
    durable storage.  Evidence is a gate, so malformed containers/items are
    rejected rather than repaired or guessed.
    """
    if not isinstance(value, list):
        return [], "invalid_evidence_container"

    normalized: List[str] = []
    seen = set()
    for item in value[:8]:
        if not isinstance(item, str):
            return [], "invalid_evidence_item"
        text = item.strip()[:240]
        # A single character cannot identify a source title or a falsifiable
        # fact.  Reject the whole proposal instead of silently dropping parts
        # of an already malformed evidence array.
        if len(text) <= 1:
            return [], "invalid_evidence_item"
        if text not in seen:
            seen.add(text)
            normalized.append(text)

    if not normalized:
        return [], "insufficient_structured_evidence"
    return normalized, ""


def infer_default_holding_period(topic: str) -> int:
    """根据议题给默认验证窗口，作为模型缺省值的后备。"""
    return _normalize_expected_days(None, topic)


def normalize_proposal_holding_period(proposal: Dict, topic: str) -> int:
    context = " ".join(
        str(proposal.get(key, ""))
        for key in ("thesis", "sector", "holding_period_reason")
    )
    return _normalize_expected_days(
        proposal.get("holding_period"),
        f"{topic} {context}",
    )

logger = logging.getLogger(__name__)

RUNNER_SHUTDOWN_POLL_SECONDS = 0.5
RUNNER_SHUTDOWN_GRACE_SECONDS = 130.0
RUNNER_SHUTDOWN_POLL_COUNT = int(
    RUNNER_SHUTDOWN_GRACE_SECONDS / RUNNER_SHUTDOWN_POLL_SECONDS
)


def parse_args(argv: list[str] | None = None):
    parser = argparse.ArgumentParser(description="Sovereign Hall continuous discussion runner")
    parser.add_argument("--once", action="store_true", help="只运行一轮后退出")
    parser.add_argument("--max-rounds", type=int, default=0, help="最多运行轮数，0 表示无限")
    parser.add_argument("--skip-preflight", action="store_true", help="跳过 LLM/Embedding/搜索联通性检查")
    parser.add_argument("--storage-maintenance-only", action="store_true",
                        help="只执行一次本地存储维护并退出，不启动研究或模型请求")
    parser.add_argument(
        "--local-only",
        action="store_true",
        default=False,
        help="仅使用本地资料并禁止网络搜索（可选）；省略时允许系统使用既有联网研究能力",
    )
    return parser.parse_args(argv)


def cli_args_can_run_without_instance_lock(argv: list[str] | None = None) -> bool:
    """Allow pure CLI help to work while a long discussion runner is active."""
    args = sys.argv[1:] if argv is None else argv
    return any(arg in {"-h", "--help"} for arg in args)


def install_sigterm_shutdown_handler(
    loop: asyncio.AbstractEventLoop,
    callback: Callable[[], None],
) -> Callable[[], None]:
    """Route SIGTERM through asyncio so the active round can be finalized.

    Production replacement deliberately sends SIGTERM to the old canonical
    runner.  The default process action exits immediately and bypasses the
    per-round ``CancelledError`` handler, leaving the durable round between
    stages.  Keep SIGINT's normal interactive behaviour and make only SIGTERM
    cooperative here.
    """
    previous = signal.getsignal(signal.SIGTERM)
    installed_on_loop = False
    try:
        loop.add_signal_handler(signal.SIGTERM, callback)
        installed_on_loop = True
    except (NotImplementedError, RuntimeError, ValueError):
        def synchronous_handler(_signum, _frame):
            loop.call_soon_threadsafe(callback)

        signal.signal(signal.SIGTERM, synchronous_handler)

    def cleanup() -> None:
        if installed_on_loop:
            loop.remove_signal_handler(signal.SIGTERM)
        signal.signal(signal.SIGTERM, previous)

    return cleanup


async def run_with_graceful_shutdown(
    main_factory: Callable[[], Awaitable[Any]],
    *,
    install_handler: Callable[
        [asyncio.AbstractEventLoop, Callable[[], None]],
        Callable[[], None],
    ] = install_sigterm_shutdown_handler,
) -> None:
    """Run the canonical loop and turn SIGTERM into one orderly cancellation."""
    loop = asyncio.get_running_loop()
    main_task = asyncio.create_task(run_with_database_recovery(main_factory))
    shutdown_request_count = 0

    def request_shutdown() -> None:
        nonlocal shutdown_request_count
        if main_task.done():
            return
        shutdown_request_count += 1
        if shutdown_request_count == 1:
            logger.warning("SIGTERM received; finalizing the active research round")
        else:
            # A long-running adapter may catch/cancel its own child and consume
            # the first CancelledError.  Re-deliver cancellation on a repeated
            # cooperative signal so a stale runner cannot retain the singleton
            # lock forever.  Durable terminal writes remain idempotent.
            logger.warning(
                "Repeated SIGTERM received; re-delivering cancellation "
                "(request=%s)",
                shutdown_request_count,
            )
        main_task.cancel()

    cleanup = install_handler(loop, request_shutdown)
    try:
        await main_task
    except asyncio.CancelledError:
        if not shutdown_request_count:
            raise
        logger.info("Canonical runner finished cooperative SIGTERM shutdown")
    finally:
        cleanup()


async def run_with_database_recovery(main_factory, *, retry_seconds=5):
    """Reinitialize only after a transient SQLite failure and full cleanup.

    The existing round recovery preserves committed business terminals and
    closes only abandoned unfinished research. No fills or model calls are
    replayed here; a new loop reads the durable account and experiment identity.
    """
    attempts = 0
    while True:
        try:
            return await main_factory()
        except sqlite3.OperationalError as exc:
            code = getattr(exc, 'sqlite_errorcode', 0) & 255
            if code not in {sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED, sqlite3.SQLITE_FULL}:
                raise
            attempts += 1
            delay = min(60, retry_seconds * attempts)
            logger.exception("DATABASE_RUNTIME_RECOVERY attempt=%s retry_seconds=%s code=%s",
                             attempts, delay, getattr(exc, 'sqlite_errorname', code))
            await asyncio.sleep(delay)


async def persist_sigterm_round_terminal(round_coordinator, round_id: str) -> None:
    """Persist SIGTERM while preserving an already-written business terminal.

    Inner pipeline cancellation handlers must not pre-empt this write with a
    generic ``failed`` terminal. If the execution/research outcome is already
    durable, SIGTERM interrupted only reflection/finalization and is appended
    as separate audit metadata. Otherwise shutdown is the canonical failure.
    """
    await round_coordinator.interrupt_for_shutdown(
        round_id,
        signal_name="SIGTERM",
    )


def kill_existing_run_discussion_instances() -> list[int]:
    """Stop any other ``python -m sovereign_hall.run_discussion`` processes.

    Returns the list of PIDs that were signalled. The current process and its
    ancestor chain are always excluded.  The latter matters when the runner is
    launched under ``screen``: its wrapper command contains ``run_discussion``
    too, but killing that wrapper tears down the new process before it can
    acquire the instance lock.  Unrelated old screen wrappers are still torn
    down via ``screen -X quit`` so their child Python is reaped too.
    """
    import subprocess

    own_pid = os.getpid()
    signalled: list[int] = []
    try:
        result = subprocess.run(
            ["ps", "-eo", "pid=,ppid=,args="],
            check=False,
            text=True,
            capture_output=True,
            timeout=10,
        )
    except Exception as exc:
        logger.warning("启动前进程扫描失败: %s", exc)
        return signalled

    processes: List[tuple[int, int, str]] = []
    parent_by_pid: Dict[int, int] = {}
    for line in result.stdout.splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            pid_str, ppid_str, args = line.split(None, 2)
            pid = int(pid_str)
            ppid = int(ppid_str)
        except ValueError:
            continue
        processes.append((pid, ppid, args))
        parent_by_pid[pid] = ppid

    protected_pids = {own_pid}
    cursor = own_pid
    while cursor in parent_by_pid:
        parent = parent_by_pid[cursor]
        if parent <= 0 or parent in protected_pids:
            break
        protected_pids.add(parent)
        cursor = parent

    screen_sessions: set[str] = set()
    for pid, _ppid, args in processes:
        if pid in protected_pids:
            continue
        if "run_discussion" not in args:
            continue
        tokens = args.split()
        first_token = tokens[0] if tokens else ""
        if first_token.endswith("grep") or first_token.endswith("/ps"):
            continue
        executable = Path(first_token).name.lower()
        if executable == "screen":
            for index, token in enumerate(tokens[:-1]):
                if token in {"-S", "-dmS"}:
                    screen_sessions.add(f"{pid}.{tokens[index + 1]}")
                    break
                if token.startswith("-S") and len(token) > 2:
                    screen_sessions.add(f"{pid}.{token[2:]}")
                    break
            # screen -S accepts partial names. Pin the old PID as well so an
            # already-exited wrapper cannot match a replacement with the same
            # name or prefix and terminate our own runner during startup.
            # Signalling the wrapper first may SIGHUP its Python child before
            # that child can persist the SIGTERM terminal.  The real runner is
            # signalled below; the wrapper is reaped only after the grace wait.
            continue
        if not executable.startswith("python"):
            continue
        is_real_runner = any(
            token == "run_discussion.py"
            or token.endswith("/run_discussion.py")
            or token == "sovereign_hall.run_discussion"
            for token in tokens
        )
        if not is_real_runner:
            continue
        try:
            os.kill(pid, 15)
            signalled.append(pid)
            print(f"   🛑 已向旧 run_discussion 进程发送 SIGTERM: pid={pid}")
        except ProcessLookupError:
            continue
        except PermissionError:
            print(f"   ⚠️ 无权限停止 pid={pid}（可能属于其他用户）")

    alive: list[int] = []
    if signalled:
        alive = list(signalled)
        for _ in range(RUNNER_SHUTDOWN_POLL_COUNT):
            time.sleep(RUNNER_SHUTDOWN_POLL_SECONDS)
            remaining = []
            for pid in alive:
                try:
                    os.kill(pid, 0)
                    remaining.append(pid)
                except ProcessLookupError:
                    continue
                except PermissionError:
                    continue
            alive = remaining
            if not alive:
                break
        if alive:
            logger.error(
                "Old runner(s) did not cooperatively exit within %.1fs; "
                "refusing SIGKILL to preserve active round durability: %s",
                RUNNER_SHUTDOWN_GRACE_SECONDS,
                alive,
            )
            print(
                "   ⛔ 旧 runner 未在 "
                f"{RUNNER_SHUTDOWN_GRACE_SECONDS:.0f} 秒内协作退出；"
                "拒绝 SIGKILL 和 screen 清理，新实例将由单实例锁安全阻止"
            )

    for session in (() if alive else screen_sessions):
        try:
            subprocess.run(
                ["screen", "-S", session, "-X", "quit"],
                check=False,
                timeout=5,
            )
            print(f"   🛑 已关闭 screen 会话: {session}")
        except Exception as exc:
            logger.debug("screen 会话 %s 关闭失败: %s", session, exc)

    return signalled


async def run_startup_preflight(llm, spiders, *, check_search: bool = True) -> bool:
    """Verify external dependencies before burning a research round."""
    print("\n🔌 启动前联通性检查...")
    checks = []

    async def _check_llm():
        response = await asyncio.wait_for(
            llm.chat(
                system="只输出最终答案。",
                user="联通性检查：只回复 OK",
                temperature=0.0,
                max_tokens=80,
                use_cache=False,
            ),
            timeout=90,
        )
        if not response or "OK" not in str(response).upper():
            raise RuntimeError(f"LLM 响应异常: {str(response)[:120]}")

    async def _check_embedding():
        vector = await asyncio.wait_for(
            llm.get_embedding("联通性检查"),
            timeout=60,
        )
        if not isinstance(vector, list) or not vector:
            raise RuntimeError("Embedding 返回空向量")

    async def _check_reviewer():
        response = await asyncio.wait_for(llm.reviewer.chat(
            system="只输出最终答案。", user="联通性检查：只回复 OK",
            temperature=0.0, max_tokens=80), timeout=45)
        if "OK" not in str(response).upper():
            raise RuntimeError("K3.1 final reviewer returned no completed health response")

    async def _check_search():
        docs = await asyncio.wait_for(
            spiders.aggressive_search(["A股 最新消息"], max_results_per_query=1),
            timeout=90,
        )
        if not docs:
            raise RuntimeError("搜索返回空结果")

    configured_checks = [
        ("LLM", _check_llm, True),
        ("Embedding", _check_embedding, True),
    ]
    if getattr(llm, "collaboration_enabled", False) is True:
        configured_checks.append(("K3.1终审", _check_reviewer, False))
    if check_search:
        configured_checks.append(("搜索", _check_search, False))
    else:
        print("   🚫 搜索: local-only 硬门禁用资料联网")

    for name, check, required in configured_checks:
        try:
            await check()
            checks.append((name, True, "OK", required))
            print(f"   ✅ {name}: OK")
        except Exception as exc:
            detail = str(exc)[:300] or exc.__class__.__name__
            checks.append((name, False, detail, required))
            status = "❌" if required else "⚠️"
            print(f"   {status} {name}: {detail}")

    failed = [item for item in checks if not item[1] and item[3]]
    if failed:
        print("\n❌ 联通性检查未通过，本次不启动 run_discussion。")
        for name, _, detail, _ in failed:
            print(f"   - {name}: {detail}")
        return False

    optional_failed = [item for item in checks if not item[1] and not item[3]]
    if optional_failed:
        print("\n⚠️ 部分可选服务暂不可用；保留持仓维护，后续轮次重试。K3.1缺席的提案不能进入执行。")

    print("✅ 联通性检查通过\n")
    return True


class SingleInstanceLock:
    """Prevent two discussion runners from writing the same SQLite DB at once."""

    def __init__(self, lock_path: Path):
        self.lock_path = lock_path
        self._handle = None

    def __enter__(self):
        self.lock_path.parent.mkdir(parents=True, exist_ok=True)
        self._handle = self.lock_path.open("a+", encoding="utf-8")
        try:
            fcntl.flock(self._handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            self._handle.seek(0)
            holder = self._handle.read().strip() or "unknown"
            self._handle.close()
            self._handle = None
            raise RuntimeError(
                f"run_discussion.py is already running (lock: {self.lock_path}, holder: {holder})"
            )

        self._handle.seek(0)
        self._handle.truncate()
        from sovereign_hall.services.storage_governor import (
            production_source_mtime_ns,
        )

        source_mtime_ns = production_source_mtime_ns(Path(__file__))
        self._handle.write(
            f"pid={os.getpid()} started_at={datetime.now().isoformat()} "
            f"source_mtime_ns={source_mtime_ns}\n"
        )
        self._handle.flush()
        return self

    def __exit__(self, exc_type, exc, tb):
        if self._handle:
            with contextlib.suppress(Exception):
                self._handle.seek(0)
                self._handle.truncate()
                fcntl.flock(self._handle.fileno(), fcntl.LOCK_UN)
                self._handle.close()
        self._handle = None


def count_open_file_handles(target_path: Path) -> int:
    """Best-effort fd count for long-running resource leak diagnostics."""
    target = str(target_path.resolve())
    fd_dir = Path("/proc/self/fd")
    if not fd_dir.exists():
        fd_dir = Path("/dev/fd")
    if not fd_dir.exists():
        return -1

    count = 0
    for fd in fd_dir.iterdir():
        try:
            if os.path.realpath(fd) == target:
                count += 1
        except OSError:
            continue
    return count

# ============================================================================
# 预设议题池 - 定期轮换，避免重复
# ============================================================================
TOPIC_POOL = [
    # 科技赛道
    "AI算力产业链投资机会",
    "半导体国产替代进程分析",
    "云计算行业发展趋势",
    "新能源汽车智能化方向",
    "消费电子复苏前景",
    # 消费赛道
    "白酒行业库存周期",
    "免税店行业竞争格局",
    "餐饮连锁扩张逻辑",
    "乳制品需求变化",
    "家电以旧换新政策效果",
    # 医药赛道
    "创新药出海前景",
    "医疗器械国产替代",
    "中药配方颗粒集采",
    "CXO行业景气度",
    "医疗服务价格改革",
    # 金融赛道
    "银行股高股息价值",
    "保险负债端改善",
    "券商财富管理转型",
    # 周期赛道
    "有色金属供需格局",
    "化工景气度分化",
    "地产政策效果评估",
    "工程机械周期位置",
    # 宏观策略
    "美联储加息路径影响",
    "人民币汇率走势",
    "A股市场风格切换",
    "机构仓位分析",
    # 新兴赛道
    "低空经济发展前景",
    "氢能产业链机会",
    "固态电池技术路线",
    "AI应用落地场景",
]

# 已完成议题记录文件
COMPLETED_TOPICS_FILE = project_root / "data" / "completed_topics.json"
TOKEN_BUDGET_FILE = project_root / "data" / "token_budget.json"
DEFAULT_TOPIC_COOLDOWN_HOURS = 24


class DailyTokenBudget:
    """按自然日限制 token 使用，防止异常循环无人值守失控。"""

    def __init__(self, path: Path, budget: int = None):
        self.path = path
        self.budget = int(budget or 0)
        self.today = datetime.now().strftime("%Y-%m-%d")
        self.baseline_tokens = 0
        self._load()

    def _load(self):
        if not self.path.exists():
            return
        try:
            data = json.loads(self.path.read_text(encoding="utf-8"))
            if data.get("date") == self.today:
                self.baseline_tokens = int(data.get("baseline_tokens", 0))
        except Exception as exc:
            logger.debug(f"加载Token预算状态失败: {exc}")

    def sync(self, total_tokens: int):
        if not self.budget:
            return
        current_day = datetime.now().strftime("%Y-%m-%d")
        if current_day != self.today or total_tokens < self.baseline_tokens:
            self.today = current_day
            self.baseline_tokens = total_tokens
            self._save(total_tokens)
            return
        if self.baseline_tokens <= 0:
            self.baseline_tokens = total_tokens
            self._save(total_tokens)

    def _save(self, total_tokens: int):
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            data = {
                "date": self.today,
                "baseline_tokens": self.baseline_tokens,
                "last_total_tokens": total_tokens,
                "updated_at": datetime.now().isoformat(),
            }
            self.path.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
        except Exception as exc:
            logger.debug(f"保存Token预算状态失败: {exc}")

    def used_today(self, total_tokens: int) -> int:
        if not self.budget:
            return 0
        self.sync(total_tokens)
        used = max(0, total_tokens - self.baseline_tokens)
        self._save(total_tokens)
        return used

    def exceeded(self, total_tokens: int) -> bool:
        return bool(self.budget and self.used_today(total_tokens) >= self.budget)


def load_completed_topics() -> set:
    """加载已完成的议题"""
    try:
        if COMPLETED_TOPICS_FILE.exists():
            with open(COMPLETED_TOPICS_FILE, 'r', encoding='utf-8') as f:
                return set(json.load(f))
    except Exception as exc:
        logger.warning("加载已完成议题失败，将从空集合开始: %s", exc)
    return set()


def save_completed_topics(topics: set):
    """保存已完成的议题"""
    try:
        COMPLETED_TOPICS_FILE.parent.mkdir(parents=True, exist_ok=True)
        with open(COMPLETED_TOPICS_FILE, 'w', encoding='utf-8') as f:
            json.dump(list(topics), f, ensure_ascii=False)
    except Exception as e:
        logger.warning(f"保存已完成议题失败: {e}")


def load_recent_topics(db_path: Path, hours: int = DEFAULT_TOPIC_COOLDOWN_HOURS) -> Dict[str, str]:
    """加载近期已讨论议题和最后讨论时间，用于避免短时间重复消耗 token。"""
    if hours <= 0 or not db_path.exists():
        return {}
    cutoff = (datetime.now() - timedelta(hours=hours)).isoformat()
    try:
        # sqlite3.Connection.__exit__ commits/rolls back but does not close the
        # connection.  This path runs once per production round, so relying on
        # ``with sqlite3.connect(...)`` leaked one database handle per round in
        # the long-running process.
        with contextlib.closing(sqlite3.connect(db_path)) as conn:
            rows = conn.execute(
                """
                SELECT question, MAX(created_at) AS last_discussed_at
                FROM report_conclusions
                WHERE created_at >= ?
                  AND question IS NOT NULL
                  AND question != ''
                GROUP BY question
                """,
                (cutoff,),
            ).fetchall()
        return {row[0]: row[1] for row in rows}
    except sqlite3.Error as exc:
        logger.debug(f"加载近期议题失败: {exc}")
        return {}


def _recent_topic_names(recent_topics) -> set:
    if not recent_topics:
        return set()
    if isinstance(recent_topics, dict):
        return set(recent_topics.keys())
    return set(recent_topics)


def _oldest_recent_topic(recent_topics) -> Optional[str]:
    if not recent_topics:
        return None
    recent_names = _recent_topic_names(recent_topics)
    if isinstance(recent_topics, dict):
        candidates = [
            (recent_topics.get(topic) or "", index, topic)
            for index, topic in enumerate(TOPIC_POOL)
            if topic in recent_names
        ]
        if candidates:
            return min(candidates)[2]
    return next((topic for topic in TOPIC_POOL if topic in recent_names), None)


def select_next_topic(completed_topics: set, recent_topics=None) -> Optional[str]:
    """选择下一个议题：优先选未完成的，其次循环"""
    recent_names = _recent_topic_names(recent_topics)

    remaining = [t for t in TOPIC_POOL if t not in completed_topics and t not in recent_names]
    if remaining:
        return remaining[0]

    if completed_topics:
        logger.info("议题池已完成一轮，重置完成记录并进入下一轮")
        completed_topics.clear()
        save_completed_topics(completed_topics)
        remaining = [t for t in TOPIC_POOL if t not in recent_names]
        if remaining:
            return remaining[0]

    fallback = _oldest_recent_topic(recent_topics)
    if fallback:
        logger.warning("所有议题都在近期冷却期内，选择最久未讨论议题继续: %s", fallback)
        return fallback

    logger.warning("没有可用议题，暂停新研究轮次")
    return None


def prioritize_deployment_research(
    topic: str,
    assets: Optional[Dict[str, Any]] = None,
    redeployment_state: Optional[Dict[str, Any]] = None,
) -> str:
    """Turn a sector topic into a candidate-comparison task when cash is stranded.

    This changes only the research objective.  It never inserts a ticker,
    relaxes the evidence/committee/realtime-price gates, or treats operational
    cash as a risk position.
    """
    assets = assets or {}
    if not assets.get("valuation_complete"):
        # The ledger cash is observable even when holdings cannot be marked.
        # Do not invent NAV/ratio or execute a trade, but retain the research
        # objective instead of losing it at every close or provider outage.
        from sovereign_hall.core.config import get_config
        known_cash = float(assets.get("cash") or 0.0)
        min_unit = int(get_config().get("simulation", {}).get("min_unit", 100) or 100)
        if known_cash >= max(1, min_unit):
            return (
                f"{topic}｜账本现金{known_cash:.2f}元待研究"
                "（账户估值不完整，不推算净值或投入率）资金部署候选证据比较"
            )
        return topic

    total_assets = float(assets.get("total_assets") or 0.0)
    deployment_gap = float(assets.get("deployment_gap") or 0.0)
    invested_ratio = float(assets.get("invested_ratio") or 0.0)
    positions = assets.get("positions") or {}
    if total_assets <= 0:
        return topic

    state = redeployment_state or {}
    status = str(state.get("status") or "")
    if status == "blocked_valuation_incomplete":
        return topic

    # When the residual cash is too small to buy even one lot of any plausible
    # new candidate, forcing every sector topic into "candidate-comparison"
    # mode only makes the LLM correctly return [] because no executable new
    # candidate exists. That locks the loop into endless empty rounds. Held
    # positions are not "new candidates" for this research path, so the floor
    # uses a market-level constant (1.0 yuan/share covers fees+slippage on
    # the cheapest liquid A-share/ETF lots). Treat sub-lot residual cash as
    # fully deployed and let the research run with the original sector topic.
    from sovereign_hall.core.config import get_config
    min_unit = int(get_config().get("simulation", {}).get("min_unit", 100) or 100)
    new_candidate_floor_price = 1.0
    cheapest_new_lot_cost = min_unit * new_candidate_floor_price
    if deployment_gap > 0 and deployment_gap < cheapest_new_lot_cost:
        return topic

    # The 80% invested-ratio threshold is a health/failure boundary, not the
    # portfolio's deployment target.  Once the durable redeployment queue says
    # that otherwise usable cash is blocked only by the absence of an approved
    # candidate, keep online research focused on executable candidate evidence
    # even when the book is above that health floor.  The old 20% material-gap
    # shortcut stranded smaller but still actionable cash indefinitely and
    # caused ordinary sector searches to keep proposing structurally
    # unaffordable names.  This changes only the research objective: no ticker
    # is inserted and all evidence, committee, realtime-quote and lot gates
    # remain authoritative.
    blocker_code = str(state.get("blocker_code") or "")
    candidate_research_required = (
        status
        in {
            "blocked_no_approved_candidates",
            "partially_redeployed",
            "pending_approved_candidates",
        }
        or blocker_code
        in {
            "missing_approved_candidates",
            "released_capital_pending_redeployment",
            "residual_operational_cash",
        }
    )
    if not candidate_research_required:
        material_gap = max(1.0, total_assets * 0.20)
        if deployment_gap < material_gap or invested_ratio >= 0.80:
            return topic
    if deployment_gap <= 0.01:
        return topic

    book_state = (
        "空仓"
        if not positions
        else f"待部署{deployment_gap:.2f}元（已投入{invested_ratio:.0%}）"
    )
    return f"{topic}｜{book_state}资金部署候选证据比较"


def bounded_sync_index_batch(documents: List[Any], limit: int) -> List[Any]:
    """Bound synchronous wiki indexing without dropping SQLite persistence.

    The complete search result is persisted to ``documents`` first.  The wiki
    can lazily migrate the rest from SQLite on later searches, so indexing an
    evidence-sized batch here keeps the research-to-committee path responsive.
    """
    bounded_limit = max(int(limit or 0), 0)
    return list(documents or [])[:bounded_limit] if bounded_limit else []


def bound_round_source_lineage(
    documents: List[Any],
    resolved_lineage: List[List[str]],
    max_links: int,
) -> tuple[List[Any], List[str], Dict[str, int]]:
    """Select a traceable evidence set without partially linking a document.

    A derived Wiki document can legitimately resolve to several canonical raw
    sources.  The storage hard cap protects SQLite, but raising after research
    caused the production loop to fail and retry the same source-heavy topic.
    Keep documents in presentation order, skip an entire document when adding
    all of its lineage would exceed the cap, and continue scanning so smaller
    later documents can still participate.  This guarantees that every
    document sent to stage2 has its complete canonical lineage persisted.
    """
    source_documents = list(documents or [])
    source_lineage = list(resolved_lineage or [])
    if len(source_documents) != len(source_lineage):
        raise ValueError(
            "document lineage alignment mismatch: "
            f"documents={len(source_documents)} lineage={len(source_lineage)}"
        )

    link_limit = max(int(max_links or 0), 1)
    selected_documents: List[Any] = []
    selected_ids: set[str] = set()
    resolved_ids: set[str] = set()
    untraceable_documents = 0
    capacity_excluded_documents = 0

    for document, document_ids in zip(source_documents, source_lineage):
        canonical_ids = {
            str(document_id).strip()
            for document_id in (document_ids or [])
            if document_id and str(document_id).strip()
        }
        if not canonical_ids:
            untraceable_documents += 1
            continue
        resolved_ids.update(canonical_ids)
        new_ids = canonical_ids - selected_ids
        if len(selected_ids) + len(new_ids) > link_limit:
            capacity_excluded_documents += 1
            continue
        selected_documents.append(document)
        selected_ids.update(canonical_ids)

    return (
        selected_documents,
        sorted(selected_ids),
        {
            "presented_document_count": len(source_documents),
            "resolved_document_count": (
                len(source_documents) - untraceable_documents
            ),
            "traceable_document_count": len(selected_documents),
            "untraceable_document_count": untraceable_documents,
            "capacity_excluded_document_count": capacity_excluded_documents,
            "resolved_source_count_before_limit": len(resolved_ids),
            "lineage_limit": link_limit,
        },
    )


def canonical_proposal_ticker(value: Any) -> str | None:
    """Accept a local code or its matching SH/SZ suffix at proposal intake."""
    from sovereign_hall.services.market_data import MarketDataService

    match = re.fullmatch(r"([0-9]{6})(?:\.(SH|SZ))?", str(value or "").strip().upper())
    if not match:
        return None
    ticker, venue = match.groups()
    if not MarketDataService.is_supported_ticker(ticker):
        return None
    if venue and venue.lower() != MarketDataService.infer_market(ticker):
        return None
    return ticker


def dedupe_proposals(proposals: List[Dict]) -> List[Dict]:
    """同一轮内按标的和方向去重，保留置信度最高的提案。"""
    by_key = {}
    for proposal in proposals:
        ticker = canonical_proposal_ticker(proposal.get("ticker"))
        if ticker is None:
            continue
        direction = str(proposal.get("direction", "long")).strip().lower()
        key = (ticker, direction)
        previous = by_key.get(key)
        if previous is None or float(proposal.get("confidence", 0)) > float(previous.get("confidence", 0)):
            by_key[key] = proposal | {"ticker": ticker, "direction": direction}
    return list(by_key.values())


def filter_repeated_rejection_proposals(
    proposals: List[Dict],
    rejection_memory: List[Dict[str, Any]],
    *,
    now: Optional[datetime] = None,
    rejection_threshold: int = 3,
    cooldown_days: int = 1,
) -> tuple[List[Dict], List[Dict[str, str]]]:
    """Hard-stop unchanged, repeatedly rejected research candidates.

    Prompt reminders alone did not stop the same ETF from being reconsidered
    dozens of times.  A candidate under cooldown may re-enter only with an
    explicit rejection point, a new local evidence delta, and traceable evidence
    labels.  This is a research/committee gate, not a trading blacklist.
    """
    now_value = now or datetime.now()
    memory_by_ticker: Dict[str, Dict[str, Any]] = {}
    for row in rejection_memory:
        if row.get("code") not in {"committee_hold", "heuristic_entry_veto"}:
            continue
        if not row.get("feedback_usable", True):
            continue
        ticker = str(row.get("ticker") or "").strip().upper()
        if not ticker:
            continue
        previous = memory_by_ticker.get(ticker)
        if previous is None or int(row.get("rejection_count") or 0) > int(
            previous.get("rejection_count") or 0
        ):
            memory_by_ticker[ticker] = row

    eligible: List[Dict] = []
    suppressed: List[Dict[str, str]] = []
    for proposal in proposals:
        ticker = str(proposal.get("ticker") or "").strip().upper()
        memory = memory_by_ticker.get(ticker)
        if not memory or int(memory.get("rejection_count") or 0) < rejection_threshold:
            eligible.append(proposal)
            continue
        try:
            last_seen = datetime.fromisoformat(str(memory.get("last_seen_at") or ""))
            age_days = max(0, (now_value.date() - last_seen.date()).days)
        except (TypeError, ValueError):
            age_days = cooldown_days
        if age_days >= cooldown_days:
            eligible.append(proposal)
            continue

        resolved_rejection = str(proposal.get("resolved_rejection") or "").strip()
        evidence_delta = str(proposal.get("evidence_delta") or "").strip()
        evidence = proposal.get("evidence") or []
        has_traceable_delta = (
            len(resolved_rejection) >= 4
            and len(evidence_delta) >= 12
            and isinstance(evidence, list)
            and any(str(item).strip() for item in evidence)
        )
        if has_traceable_delta:
            eligible.append(proposal)
            continue

        suppressed.append({
            "code": "repeated_candidate_cooldown",
            "ticker": ticker,
            "reason": (
                f"近{cooldown_days}天已有{int(memory.get('rejection_count') or 0)}次证据型拒绝；"
                "本提案未同时给出resolved_rejection、evidence_delta和可追溯evidence，"
                "不进入投委会，避免无变化重复消耗"
            ),
        })
    return eligible, suppressed


def build_lessons_with_heuristic_context(
    lessons_prompt: str = "",
    redeployment_context: str = "",
) -> str:
    """Append local heuristic and simulated-redeployment memory to prompts."""
    parts = []
    if lessons_prompt and lessons_prompt.strip():
        parts.append(lessons_prompt.strip())
    heuristic_prompt = format_heuristic_prompt_context()
    if heuristic_prompt:
        parts.append(heuristic_prompt)
    if redeployment_context and redeployment_context.strip():
        parts.append(redeployment_context.strip())
    clean, removed = sanitize_account_policy_memory("\n\n".join(parts))
    if removed:
        logger.warning("RUNTIME_POLICY_MEMORY_QUARANTINED count=%s", len(removed))
    return "\n\n".join(part for part in (clean, format_runtime_execution_policy()) if part)


async def record_proposal_lot_screening_event(
    round_coordinator,
    round_id: str | None,
    rejections: List[Dict[str, Any]],
) -> None:
    """Attach fresh quote lineage for proposal lot rejections to the round.

    This is a research-screening audit event, not an execution quote snapshot.
    Missing/stale quotes never enter ``rejections`` and therefore cannot create
    a durable price record or eliminate a committee candidate.
    """
    if not round_coordinator or not round_id or not rejections:
        return
    quote_rejections = []
    for item in rejections:
        quote_rejections.append({
            "ticker": str(item.get("ticker") or ""),
            "code": str(item.get("code") or "proposal_lot_infeasible"),
            "price": float(item.get("reference_price") or 0.0),
            "provider": str(item.get("quote_source") or ""),
            "fetched_at": str(item.get("quote_fetched_at") or ""),
            "purpose": str(
                item.get("quote_purpose")
                or "proposal_lot_feasibility_screening"
            ),
            "max_executable_quote": float(
                item.get("max_executable_quote") or 0.0
            ),
        })
    await round_coordinator.record_event(
        round_id,
        "ProposalLotFeasibilityRejected",
        {
            "rejection_count": len(quote_rejections),
            "rejections": quote_rejections,
        },
    )


# ============================================================================
# 阶段1：海量信息搜索（高并发）
# ============================================================================
SEARCH_PIPELINE_FAILURE_STATUSES = frozenset(
    {
        "search_query_generation_failed",
        "search_query_gate_blocked_all",
        "external_search_unavailable",
    }
)


def classify_search_source_availability(audit: Dict[str, Any]) -> str:
    """Classify whether a production round actually reached usable web sources.

    An empty result is not automatically ``no_evidence``.  When no provider
    succeeded (or no safe query could reach a provider), the research system
    failed before evidence collection.  Keeping that case separate prevents a
    stale local-vector fallback from being presented as this round's fresh
    network research.
    """
    if not bool(audit.get("network_enabled", True)):
        return "network_disabled"

    result_count = int(audit.get("result_document_count") or 0)
    if result_count > 0:
        return "sources_available"

    submitted = int(audit.get("submitted_query_count") or 0)
    accepted = int(audit.get("provider_accepted_count") or 0)
    if submitted <= 0:
        return "search_query_generation_failed"
    if accepted <= 0:
        return "search_query_gate_blocked_all"

    provider_health = dict(audit.get("provider_health") or {})

    def metric_total(name: str) -> int:
        return sum(
            int(value or 0)
            for value in dict(provider_health.get(name) or {}).values()
        )

    successful_calls = metric_total("success_counts")
    attempted_calls = metric_total("attempted_counts")
    failed_calls = metric_total("failure_counts")
    circuit_skips = metric_total("skipped_open_circuit_counts")
    if successful_calls > 0:
        if metric_total("empty_success_counts") == successful_calls:
            return "provider_no_results"
        # Providers returned results, but the document validity filter removed
        # all of them. Legacy reports lack the empty-result counter.
        return "provider_results_filtered_out"
    if attempted_calls > 0 or failed_calls > 0 or circuit_skips > 0:
        return "external_search_unavailable"
    return "empty_without_provider_diagnostics"


async def stage1_mass_search(
    llm,
    spiders,
    topic: str,
    query_count: int = 30,
    *,
    round_coordinator=None,
    round_id: str | None = None,
) -> list:
    """阶段1：海量信息搜索"""
    from sovereign_hall.core.config import get_config

    research_config = get_config().get("research", {})
    max_results_per_query = int(research_config.get("search_results_per_query", 10) or 10)
    deployment_deep_fetch_max_docs = int(
        research_config.get("deployment_deep_fetch_max_docs", 12) or 12
    )
    stage2_doc_chars = int(research_config.get("stage2_doc_chars", 1200) or 1200)

    logger.info(f"========== 阶段1：海量信息搜索 - 议题: {topic} ==========")
    print("\n" + "="*60)
    print(f"📡 阶段1：海量信息搜索 - 议题: {topic}")
    print("="*60)

    # 清理议题关键词:取议题主体（"｜"前的部分），剥离抽象后缀，
    # 让搜索词聚焦在具体行业/主题名词上。否则像 "有色金属供需格局"
    # 这样的 8 字短语作为前缀拼到每条查询上，会把 Bing/DDG 的结果
    # 偏到泛行业分析文章，stage2 拿不到具体的公司/ETF 财务证据。
    raw_topic_head = topic.split("｜", 1)[0].strip()
    abstract_suffixes = (
        "供需格局", "供需", "格局", "前景", "景气度",
        "投资逻辑", "投资机会", "发展趋势", "趋势",
        "现状", "展望", "分析", "研究", "行业", "板块",
        "周期", "基本面",
    )
    topic_keyword = raw_topic_head
    # 循环剥除复合后缀（例如 "新能源车产业链投资机会研究" 需要先剥 "研究"
    # 再剥 "投资机会"），但保留至少 2 字的核心词，避免把短议题剥光。
    changed = True
    while changed and len(topic_keyword) > 2:
        changed = False
        for suffix in abstract_suffixes:
            if (
                topic_keyword.endswith(suffix)
                and len(topic_keyword) > len(suffix)
            ):
                topic_keyword = topic_keyword[: -len(suffix)].strip()
                changed = True
                break
    if not topic_keyword:
        topic_keyword = raw_topic_head

    deployment_research = "资金部署候选证据比较" in topic
    research_as_of = datetime.now().astimezone()

    # 构建更丰富的种子词
    seeds = {
        "sector": [topic_keyword, f"{topic_keyword}行业", f"{topic_keyword}产业链"],
        "macro": ["A股", "股票市场", "投资策略"],
        "stocks": [],
    }

    # 添加更多变体
    extra_queries = [
        f"{topic_keyword} 最新消息",
        f"{topic_keyword} 政策",
        f"{topic_keyword} 行情",
        f"{topic_keyword} 研报",
        f"{topic_keyword} 龙头",
    ]
    if deployment_research:
        # "集采" 只在医药/器械行业有意义，对有色金属/新能源/TMT 等行业
        # 是浪费查询槽且会污染结果（搜不到对应内容，provider 还可能因为
        # 0 结果被误判失败）。改成按行业关键词条件性添加。
        medical_sectors = ("医药", "医疗", "器械", "耗材", "药品", "生物",
                           "疫苗", "CXO", "体外诊断")
        is_medical = any(tag in topic_keyword for tag in medical_sectors)

        deployment_extra: List[str] = [
            f"{topic_keyword} {research_as_of:%Y年%m月} 最新公告 业绩",
            f"{topic_keyword} {research_as_of:%Y年%m月} ETF 规模 资金流向",
        ]
        if is_medical:
            deployment_extra.append(f"{topic_keyword} 集采结果 中标企业")

        deployment_extra.extend([
            f"{topic_keyword} 上市公司 营收 毛利率",
            f"{topic_keyword} 龙头 财报 现金流",
            f"{topic_keyword} 候选公司 估值对比",
            f"{topic_keyword} 场内ETF 基金代码 规模 成交额",
            f"{topic_keyword} ETF 跟踪指数 流动性 费率",
            f"{topic_keyword} 机构调研 订单份额",
            f"{topic_keyword} 业绩催化 验证时间",
            f"{topic_keyword} 风险 失效条件",
            f"{topic_keyword} 资金流向",
        ])
        # 把通用变体放到最后，让具体证据查询优先占满查询槽
        extra_queries = [*deployment_extra, *extra_queries]

    # 生成搜索词
    from sovereign_hall.services.spider_service import SearchQueryGenerator

    query_gen = SearchQueryGenerator(llm)
    from sovereign_hall.services.research_query_policy import (
        FEEDBACK_QUERY_POLICY, load_topic_research_gaps, select_research_queries,
    )
    query_policy = research_config.get('query_selection_policy', 'legacy')
    research_feedback = []
    feedback_status = 'disabled'
    if query_policy == FEEDBACK_QUERY_POLICY and round_coordinator:
        try:
            research_feedback = await load_topic_research_gaps(
                round_coordinator.db_service, raw_topic_head, as_of=research_as_of,
            )
            feedback_status = 'loaded' if research_feedback else 'no_eligible_feedback'
        except Exception as exc:
            feedback_status = 'read_failed'
            logger.warning('Research gap read failed: %s', type(exc).__name__)
    queries = await query_gen.generate_queries(
        count=query_count,
        seeds=seeds,
        topic=topic_keyword,
        research_as_of=research_as_of,
        research_feedback=research_feedback,
    )

    print(f"\n生成 {len(queries)} 个搜索词")
    print(f"示例: {queries[:5]}")

    # 合并额外查询词并去重（保序）
    # Deployment recovery queries carry required company/ETF evidence fields
    # and must not be crowded out when the query generator already returns the
    # full count.  Other research keeps the generated-query-first order.
    all_queries, selection_audit = select_research_queries(
        queries, extra_queries, count=query_count, deployment=deployment_research,
        policy=query_policy, has_feedback=bool(research_feedback),
        generation_mode=query_gen.last_validation_report.get('generation_mode', 'fallback'),
    )

    raw_docs = await spiders.aggressive_search(
        all_queries,
        max_results_per_query=max_results_per_query,
    )
    generator_gate = dict(getattr(query_gen, "last_validation_report", {}) or {})
    provider_gate = dict(getattr(spiders, "last_query_gate_report", {}) or {})
    search_audit = {
        "research_as_of": research_as_of.isoformat(),
        "time_contract": "research_query_time_v1",
        "submitted_queries": list(all_queries),
        "query_selection": {**selection_audit, 'feedback_status': feedback_status,
                            'feedback_outcome_ids': [r['outcome_id'] for r in research_feedback],
                            'feedback_round_ids': [r['round_id'] for r in research_feedback]},
        "generator_output_contract": generator_gate.get("output_contract"),
        "generator_mode": generator_gate.get("generation_mode"),
        "generator_attempts": list(generator_gate.get("attempts") or []),
        "generated_candidate_count": int(
            generator_gate.get("candidate_count") or 0
        ),
        "generated_accepted_count": int(
            generator_gate.get("accepted_count") or 0
        ),
        "generator_rejection_counts": dict(
            generator_gate.get("rejection_counts") or {}
        ),
        "generator_rejected_samples": list(
            generator_gate.get("rejected_samples") or []
        )[:3],
        "submitted_query_count": len(all_queries),
        "provider_accepted_count": int(
            provider_gate.get("accepted_count") or 0
        ),
        "provider_rejection_counts": dict(
            provider_gate.get("rejection_counts") or {}
        ),
        "provider_rejected_samples": list(
            provider_gate.get("rejected_samples") or []
        )[:3],
        "provider_health": dict(
            getattr(spiders, "last_provider_health_report", {}) or {}
        ),
        "result_document_count": len(raw_docs),
        "source_url_resolutions": [
            {"document_id": doc.id, "url": doc.url,
             "search_result_url": doc.metadata["search_result_url"],
             "method": doc.metadata["source_url_resolution"]}
            for doc in raw_docs
            if (getattr(doc, "metadata", {}) or {}).get("source_url_resolution")
            == "bing_embedded_destination_v1"
        ],
        "network_enabled": bool(getattr(spiders, "network_enabled", True)),
    }
    search_audit["availability_status"] = (
        classify_search_source_availability(search_audit)
    )
    # The orchestrator consumes the same bounded audit that is appended to the
    # durable round.  Do not infer availability again from old local documents.
    spiders.last_round_search_audit = dict(search_audit)
    if round_coordinator is not None and round_id:
        await round_coordinator.record_event(
            round_id,
            "SearchQueriesValidated",
            search_audit,
        )
    if deployment_research and raw_docs:
        initial_docs = list(raw_docs)
        evidence_docs = []
        evidence_queries = build_deployment_evidence_queries(raw_docs)
        if evidence_queries:
            logger.info(
                "阶段1：从已抓取资料中的明确代码派生 %s 个证据补强查询（无预设ticker）",
                len(evidence_queries),
            )
            evidence_docs = await spiders.aggressive_search(
                evidence_queries,
                max_results_per_query=max_results_per_query,
            )
            raw_docs = merge_documents_prefer_richer(raw_docs, evidence_docs)
        # Search hits are mostly short snippets; upgrade the strongest to full text, follow-ups first.
        evidence_keys = {
            getattr(doc, "url", "") or getattr(doc, "id", "") for doc in evidence_docs
        }
        initial_pool = [
            doc for doc in raw_docs
            if (getattr(doc, "url", "") or getattr(doc, "id", "")) not in evidence_keys
        ]
        deep_candidates = [
            doc
            for doc in rank_stage2_documents(evidence_docs) + rank_stage2_documents(initial_pool)
            if str(getattr(doc, "url", "") or "").startswith(("http://", "https://"))
            and len(str(getattr(doc, "content", "") or "")) < stage2_doc_chars
        ][:max(0, deployment_deep_fetch_max_docs)]
        fetch_audit = {
            "policy": "followup_then_ranked_snippets", "as_of": research_as_of.isoformat(),
            "initial_count": len(initial_docs), "followup_count": len(evidence_docs),
            "limit": max(0, deployment_deep_fetch_max_docs),
            "selected": [{**document_time_audit(doc),
                          "input_chars": len(str(getattr(doc, "content", "") or ""))}
                         for doc in deep_candidates],
        }
        deep_docs = []
        if deep_candidates:
            deep_docs = await spiders.parallel_fetch(
                [getattr(doc, "url", "") for doc in deep_candidates],
                extract_full_text=True,
                max_concurrent=4,
            )
            raw_docs = merge_documents_prefer_richer(raw_docs, deep_docs)
            logger.info(
                "阶段1：证据补强全文抓取 %s/%s 篇；失败保留原始摘要，不伪造正文",
                len(deep_docs), len(deep_candidates),
            )
        fetch_audit.update(
            followup_queries=evidence_queries,
            source_url_resolutions=[
                {"document_id": doc.id, "url": doc.url,
                 "search_result_url": doc.metadata["search_result_url"],
                 "method": doc.metadata["source_url_resolution"]}
                for doc in evidence_docs
                if (getattr(doc, "metadata", {}) or {}).get("source_url_resolution")
                == "bing_embedded_destination_v1"
            ],
            fetched=[{**document_time_audit(doc),
                      "content_chars": len(str(getattr(doc, "content", "") or ""))}
                     for doc in deep_docs],
            output_document_count=len(raw_docs),
        )
        spiders.last_fulltext_fetch_audit = fetch_audit
        if round_coordinator is not None and round_id:
            await round_coordinator.record_event(round_id, "ResearchFulltextAcquired", fetch_audit)

    print(f"\n抓取 {len(raw_docs)} 篇文档")
    return raw_docs


# ============================================================================
# 阶段2：深度研报生成
# ============================================================================
async def stage2_deep_research(
    llm,
    docs: list,
    topic: str,
    db_service=None,
    lessons_prompt: str = "",
    round_id: str | None = None,
    *,
    require_publication_time: bool | None = None,
) -> list:
    """阶段2：从文档中提取投资提案"""
    from sovereign_hall.core.config import get_config

    research_config = get_config().get("research", {})
    stage2_max_docs = int(research_config.get("stage2_max_docs", 30) or 30)
    stage2_doc_chars = int(research_config.get("stage2_doc_chars", 1200) or 1200)
    stage2_context_chars = int(research_config.get("stage2_context_chars", 24000) or 24000)
    diagnostic_repair_modes: List[str] = []
    detected_candidate_windows: List[Dict[str, str]] = []
    candidate_source_coverage: Dict[str, int] = {}

    async def record_stage2_diagnostic(
        status: str,
        *,
        parse_mode: str = "",
        raw_excerpt: str = "",
        reason: str = "",
    ) -> None:
        if not db_service or not hasattr(db_service, "record_research_stage_diagnostic"):
            return
        try:
            await db_service.record_research_stage_diagnostic(
                topic=topic,
                stage="stage2",
                status=status,
                parse_mode=parse_mode,
                repair_modes=diagnostic_repair_modes,
                detected_tickers=[
                    item["ticker"] for item in detected_candidate_windows
                ],
                raw_excerpt=raw_excerpt,
                reason=reason,
                source="run_discussion.stage2_deep_research",
                round_id=round_id,
            )
        except Exception as diagnostic_error:
            logger.warning("[diag] stage2 diagnostic persistence failed: %s", diagnostic_error)

    if not docs:
        print("\n⚠️ 没有文档，跳过深度研究")
        logger.warning("阶段2：没有文档，跳过深度研究")
        await record_stage2_diagnostic(
            "empty_no_documents",
            reason="阶段1没有返回任何文档；没有候选可进入投委会",
        )
        return []

    logger.info("========== 阶段2：深度研报生成 ==========")
    print("\n" + "="*60)
    print("📖 阶段2：深度研报生成")
    print("="*60)

    # 获取黑名单
    blacklist = []
    if db_service:
        try:
            blacklist = await db_service.get_blacklist()
        except Exception as e:
            logger.warning(f"Failed to get blacklist: {e}")

    # 构建黑名单提示
    blacklist_prompt = ""
    if blacklist:
        blacklist_prompt = f"""
【重要风险提示 - 必须排除以下标的】
以下标的曾有过重大风险事件或投资失败，请勿推荐：
{', '.join(blacklist[:20])}

请确保不要推荐上述任何标的。
"""

    # 过滤有效文档（降低阈值，因为搜索结果snippet通常较短）
    valid_docs = []
    for doc in docs:
        content = getattr(doc, 'content', '') or ''
        # 改为50字符阈值，并检查是否为有效内容
        if len(content) > 50 and content and content != 'None':
            valid_docs.append(doc)

    logger.info(f"[diag] stage2 valid_docs={len(valid_docs)}/{len(docs)}")
    if not valid_docs:
        # 打印第一个 doc 的属性，帮助诊断
        sample = docs[0] if docs else None
        if sample is not None:
            attrs = {k: type(getattr(sample, k, None)).__name__ for k in ('content', 'title', 'url', 'doc_id')}
            logger.warning(f"[diag] stage2 docs have no content. sample attrs={attrs}")
            logger.warning(f"[diag] sample doc repr: {repr(sample)[:300]}")
        await record_stage2_diagnostic(
            "empty_no_valid_documents",
            reason=f"阶段1返回{len(docs)}篇文档，但正文超过50字符的有效文档为0",
        )
        return []

    # Dated sources win the context budget; undated ones (header N/A) fill the rest rather than being dropped.
    require_publication_time = bool(
        research_config.get("stage2_require_publication_time", True)
        if require_publication_time is None
        else require_publication_time
    )

    AgentCls = _get_agent()

    # 构建文档摘要。联网返回顺序受查询完成顺序影响；先按“明确代码 +
    # 可核查经营数据”排序，避免有限上下文被泛行业摘要或垃圾页占满。
    valid_docs = rank_stage2_documents(valid_docs)
    if require_publication_time:
        dated_docs, undated_docs = [], []
        for doc in valid_docs:
            if document_time_audit(doc).get("publication_time_known"):
                dated_docs.append(doc)
            else:
                undated_docs.append(doc)
        valid_docs = dated_docs + undated_docs
        logger.info(
            "[diag] stage2 publication_time priority: dated=%s undated=%s",
            len(dated_docs), len(undated_docs),
        )
    if getattr(llm, "collaboration_enabled", False) is True:
        llm.remember_sources(valid_docs, round_id)
    content_text, context_audit = build_evidence_context(
        valid_docs, max_docs=stage2_max_docs, doc_chars=stage2_doc_chars,
        context_chars=stage2_context_chars,
    )
    doc_contents = [content_text[row['context_start']:row['context_end']]
                    for row in context_audit['documents']]
    research_as_of = datetime.now().astimezone().isoformat()

    if db_service is not None and round_id:
        from sovereign_hall.application.run_research_round import ResearchRoundCoordinator
        await ResearchRoundCoordinator(db_service).record_event(
            round_id, "EvidenceTimeContextPrepared", {
                "contract": "source_publication_time_v2_exact_context",
                "research_as_of": research_as_of,
                **context_audit,
                "context_chars_limit": stage2_context_chars,
                "retrieval_is_publication": False,
            },
        )
    logger.info(f"[diag] stage2 content_text len={len(content_text)}, doc_contents={len(context_audit['documents'])}")
    if not content_text:
        await record_stage2_diagnostic(
            status="empty_no_documents", parse_mode="context_budget_empty",
            reason="No complete source excerpt fits the configured evidence context budget",
        )
        return []

    # 一次性生成多个提案
    prompt = f"""
作为资深行业投资分析师，基于以下新闻/研报资料，提取3-5个具体的投资提案。

研究议题：{topic}
研究时点：{research_as_of}（本轮日期，禁止按模型记忆猜测“当前”）
时效规则：抓取时间不是发布时间；来源报告日期不等于事件/财报所属期。
日期N/A或legacy_unverified表示发布时间不可核验，不能声称“今日新增”。
旧资料可用于历史背景；当前催化必须核对原文事件日期和本轮时点，并在evidence中保留日期与来源。
不得把跨月孤立数据拼成当前持续趋势；时效证据不足时保留缺口或输出[]。
{blacklist_prompt}
{lessons_prompt}

资料：
{content_text}

筛选规则：
1. 只推荐资料中有明确新增证据支持的标的；不要为了凑数输出相似提案
2. 必须把“已验证事实”和“推断”分开写入thesis
3. ETF是空仓部署的一等候选，不是低置信度替代品；若资料能验证其跟踪指数、
   规模、流动性、折溢价和行业暴露，可按与个股相同的证据门给出confidence
4. 不得用模型记忆、常识或猜测的价格判断整手可执行性。资料未给当前价格时，
   不要把它当成买入理由，也不要凭空补价；可保留候选交由后续实时行情筛选。提案
   抽取后、投委会前会由统一行情服务重新取得新鲜实时报价并执行整手硬门。
   【近期整手不可行标的】列出的代码是行情服务实测价高于一手上限，不得再提交。
   资料中已有可执行ETF或低价候选时仍应优先比较
5. 黑名单标的一律排除；代码、名称、市场或资产类型无法相互核对时不得提交

【confidence 取值规则——重要】
本系统投委会门槛为 confidence >= 0.55。请按证据强度动态打分，不要一律给 0.7：
- confidence >= 0.75：资料中有具体标的代码 + 当期财报/订单/政策数据 + 估值或价格参照
- confidence 0.65-0.74：资料中有标的代码 + 一条具体经营数据，但估值/价格证据弱
- confidence 0.55-0.64：资料中有标的代码 + 行业逻辑或部分经营数据，但缺估值/当前价格；
  这类提案仍应输出——投委会会再做证据审计，宁可让它否决，也不要在 stage2 直接吞掉
- confidence < 0.55：只有行业概念、没有具体标的或经营数据的，不要输出

【什么时候输出 []】
只有以下情况才输出空数组：
- 资料完全不含任何 A 股/ETF 六位代码
- 资料只有泛行业宏观分析，没有任何具体公司/基金的经营或产品事实
- 代码与资料中的公司/基金名称、市场或资产类型无法一致核验
- 所有候选都已被黑名单排除

提交门槛：代码与名称可核验 + 资料中至少一条带日期或来源的标的级事实。满足即输出，
用confidence反映证据强弱，并在thesis里写明证据缺口；催化、估值、失效条件不完整
不是输出[]的理由，由投委会审计与否决。行业事实不能自动替代公司/基金事实。

JSON数组结构：
[
    {{
        "ticker": "推荐标的代码",
        "security_name": "资料明确给出的证券简称，不得猜测",
        "direction": "long或short",
        "target_position": 0.1,
        "stop_loss": 5.0,
        "take_profit": 15.0,
        "holding_period": 30,
        "holding_period_reason": "验证窗口选择理由，例如短线催化14天、财报/政策落地30天、产业趋势90-180天",
        "confidence": 0.7,
        "thesis": "事实: ...；推断: ...；新增性: ...",
        "sector": "行业分类",
        "evidence": ["来源标题或关键事实1", "来源标题或关键事实2"],
        "resolved_rejection": "若该标的近期被拒绝，逐字指出本次消除的拒绝点；否则留空",
        "evidence_delta": "新增本地资料标题/文档ID，以及它如何消除上述拒绝点；否则留空",
        "reject_if": "若出现什么情况应否决该提案"
    }}
]

重要：必须排除黑名单中的标的！
重要：holding_period 必须根据投资逻辑动态决定，范围3-180天，不要一律填30。
重要：同一标的近期重复被拒绝时，缺少resolved_rejection、evidence_delta和evidence任一项都不得重提。
重要：无法从资料确定具体标的时必须少输出或输出空数组，不得用预设ticker、模板ETF或常识猜测补位。
重要：第一个字符不是 `[` 的回答会被丢弃并触发格式重修，请勿输出任何分析文字。
"""

    try:
        logger.info(f"[diag] stage2 LLM call begin")
        response = await asyncio.wait_for(
            llm.chat(
 system="你是严谨的投资提案抽取器。只输出合法JSON；不编造资料中没有的事实；代码与名称可核验且有至少一条标的级事实时就输出提案并用confidence反映证据强弱，交由投委会审计；代码、名称、市场和资产类型无法核验，或只有行业叙事没有标的级事实时输出 []。回答第一个字符必须是 [。",
                user=prompt,
                temperature=0.3,
                max_tokens=16000
            ),
            timeout=600
        )
        logger.info(f"[diag] stage2 LLM response len={len(response or '')}, first 300: {(response or '')[:300]}")

        # 解析JSON
        proposals, parse_mode = extract_stage2_proposal_array(response)
        detected_candidate_windows = extract_stage2_candidate_windows(response)
        if (
            not proposals
            and str(response or "").strip()
            and (
                parse_mode != "explicit_empty"
                or bool(detected_candidate_windows)
            )
        ):
            # Some reasoning models put a long analysis in ``reasoning_content``
            # but omit the requested final JSON.  The LLM client necessarily
            # returns that reasoning when normal content is empty.  Give the
            # model one bounded format-repair pass over its own answer; never
            # supply a fallback ticker or ask it to create new evidence.
            logger.warning(
                "[diag] stage2 primary response was %s; requesting evidence-preserving JSON repair",
                parse_mode,
            )
            repair_prompt = f"""
把下面“原始回答”中已经明确提出、且带有具体六位A股/ETF代码和证据的投资提案转换为合法JSON数组。

硬约束：
1. 只能转换原始回答已经明确提出的标的、方向、论点和证据；不得新增ticker、ETF或事实。
2. 原始回答只有分析过程、举例、候选名单但没有明确提案，或证据不足时，输出 []。
3. 每项必须包含 ticker、direction、target_position、stop_loss、take_profit、
   holding_period、holding_period_reason、confidence、thesis、sector、evidence、
   resolved_rejection、evidence_delta、reject_if。
4. 只输出JSON数组，不要Markdown、解释或思考过程。

原始回答：
{str(response)[:20000]}
"""
            try:
                repaired_response = await asyncio.wait_for(
                    llm.chat(
                        system=(
                            "你是格式修复器，只能结构化已有提案，不能生成新提案或补造证据。"
                            "没有明确且有证据的提案时只输出[]。"
                            "回答第一个字符必须是 [ 或 ]。"
                        ),
                        user=repair_prompt,
                        temperature=0.0,
                        max_tokens=8000,
                        use_cache=False,
                    ),
                    timeout=300,
                )
                repaired, repair_mode = extract_stage2_proposal_array(repaired_response)
                diagnostic_repair_modes.append(f"format:{repair_mode}")
                primary_tickers = {
                    item["ticker"] for item in detected_candidate_windows
                }
                repaired = [
                    item
                    for item in repaired
                    if str(item.get("ticker") or "").split(".", 1)[0].upper()
                    in primary_tickers
                ]
                logger.info(
                    "[diag] stage2 repair response len=%s, parsed=%s, mode=%s",
                    len(repaired_response or ""),
                    len(repaired),
                    repair_mode,
                )
                if repaired:
                    proposals = repaired
                    parse_mode = f"repair:{repair_mode}"
            except asyncio.TimeoutError:
                logger.warning("[diag] stage2 JSON repair timed out")
            except Exception as repair_error:
                logger.warning("[diag] stage2 JSON repair failed: %s", repair_error)

        if not proposals and detected_candidate_windows:
            # A second, narrowly scoped pass adjudicates only ticker mentions
            # already present in the primary answer against the original
            # source excerpts.  It cannot introduce a ticker, source or fact.
            candidate_ticker_order = [
                item["ticker"] for item in detected_candidate_windows
            ]
            candidate_tickers = set(candidate_ticker_order)
            source_excerpts, candidate_source_coverage = (
                select_stage2_candidate_source_excerpts(
                    doc_contents,
                    candidate_ticker_order,
                    limit=12,
                )
            )
            adjudication_prompt = f"""
审计下面的“候选窗口”，判断它们是否已经被“原始资料”支持为明确、可证伪的投资提案。

允许的ticker（只可从此集合选择）：
{json.dumps(sorted(candidate_tickers), ensure_ascii=False)}

硬约束：
1. 不得新增ticker、ETF、来源或事实；不允许仅凭候选名单/举例生成提案。
2. 每个保留项必须在原始资料中找到至少两条具体证据，并给出明确long或short方向。
3. 证据不足、只有行业常识、无法区分事实与推断时必须舍弃该项。
4. 每项必须包含 ticker、direction、target_position、stop_loss、take_profit、
   holding_period、holding_period_reason、confidence、thesis、sector、evidence、
   resolved_rejection、evidence_delta、reject_if。
5. 只输出合法JSON数组；没有合格项输出[]。

候选窗口：
{json.dumps(detected_candidate_windows, ensure_ascii=False)[:12000]}

原始资料摘录：
{chr(10).join(source_excerpts)[:14000] if source_excerpts else "没有包含候选ticker的原始资料，因此必须输出[]"}
"""
            try:
                adjudicated_response = await asyncio.wait_for(
                    llm.chat(
                        system=(
                            "你是证据审计器。只允许结构化原回答和原资料共同支持的提案；"
                            "不得补造候选或事实。"
                        ),
                        user=adjudication_prompt,
                        temperature=0.0,
                        max_tokens=5000,
                        use_cache=False,
                    ),
                    timeout=300,
                )
                adjudicated, adjudication_mode = extract_stage2_proposal_array(
                    adjudicated_response
                )
                diagnostic_repair_modes.append(
                    f"candidate_adjudication:{adjudication_mode}"
                )
                adjudicated = [
                    item
                    for item in adjudicated
                    if str(item.get("ticker") or "").split(".", 1)[0].upper()
                    in candidate_tickers
                ]
                logger.info(
                    "[diag] stage2 candidate adjudication len=%s, parsed=%s, mode=%s",
                    len(adjudicated_response or ""),
                    len(adjudicated),
                    adjudication_mode,
                )
                adjudication_candidate_windows = extract_stage2_candidate_windows(
                    adjudicated_response
                )
                if (
                    not adjudicated
                    and adjudication_mode != "explicit_empty"
                    and adjudication_candidate_windows
                ):
                    # The evidence adjudicator is still an LLM and can repeat
                    # the primary model's failure mode: a long, candidate-
                    # bearing audit followed by an empty/missing JSON result.
                    # Previously that second-level format loss was silently
                    # terminal even though the same failure on the primary
                    # answer received a bounded repair.  Repair only the
                    # adjudicator's own answer and retain the original ticker
                    # allow-list; this cannot create a candidate or bypass the
                    # source-evidence audit.
                    logger.warning(
                        "[diag] stage2 candidate adjudication was %s; "
                        "requesting bounded format repair",
                        adjudication_mode,
                    )
                    adjudication_repair_prompt = f"""
把下面“证据审计回答”中已经明确通过审计、且带有具体证据的投资提案转换为合法JSON数组。

允许的ticker（只可从此集合选择）：
{json.dumps(sorted(candidate_tickers), ensure_ascii=False)}

硬约束：
1. 只能转换证据审计回答已经明确通过的标的、方向、论点和证据；不得新增ticker、ETF、来源或事实。
2. 回答只是分析过程、候选比较、否决说明，或没有明确通过审计的提案时，输出[]。
3. 每项必须包含 ticker、direction、target_position、stop_loss、take_profit、
   holding_period、holding_period_reason、confidence、thesis、sector、evidence、
   resolved_rejection、evidence_delta、reject_if。
4. 只输出合法JSON数组，不要Markdown、解释或思考过程。

证据审计回答：
{str(adjudicated_response)[:20000]}
"""
                    try:
                        adjudication_repaired_response = await asyncio.wait_for(
                            llm.chat(
                                system=(
                                    "你是格式修复器，只能结构化证据审计器已明确通过的提案；"
                                    "不能重新审计、生成候选或补造事实。没有通过项时只输出[]。"
                                ),
                                user=adjudication_repair_prompt,
                                temperature=0.0,
                                max_tokens=5000,
                                use_cache=False,
                            ),
                            timeout=300,
                        )
                        adjudication_repaired, adjudication_repair_mode = (
                            extract_stage2_proposal_array(
                                adjudication_repaired_response
                            )
                        )
                        diagnostic_repair_modes.append(
                            "candidate_adjudication_format:"
                            f"{adjudication_repair_mode}"
                        )
                        adjudication_repaired = [
                            item
                            for item in adjudication_repaired
                            if str(item.get("ticker") or "")
                            .split(".", 1)[0]
                            .upper()
                            in candidate_tickers
                        ]
                        logger.info(
                            "[diag] stage2 candidate adjudication repair "
                            "len=%s, parsed=%s, mode=%s",
                            len(adjudication_repaired_response or ""),
                            len(adjudication_repaired),
                            adjudication_repair_mode,
                        )
                        if adjudication_repaired:
                            adjudicated = adjudication_repaired
                            adjudication_mode = (
                                "format_repair:"
                                f"{adjudication_repair_mode}"
                            )
                    except asyncio.TimeoutError:
                        diagnostic_repair_modes.append(
                            "candidate_adjudication_format:timeout"
                        )
                        logger.warning(
                            "[diag] stage2 candidate adjudication format repair timed out"
                        )
                    except Exception as adjudication_repair_error:
                        diagnostic_repair_modes.append(
                            "candidate_adjudication_format:error:"
                            f"{type(adjudication_repair_error).__name__}"
                        )
                        logger.warning(
                            "[diag] stage2 candidate adjudication format repair failed: %s",
                            adjudication_repair_error,
                        )
                if adjudicated:
                    proposals = adjudicated
                    parse_mode = f"candidate_adjudication:{adjudication_mode}"
            except asyncio.TimeoutError:
                diagnostic_repair_modes.append("candidate_adjudication:timeout")
                logger.warning("[diag] stage2 candidate adjudication timed out")
            except Exception as adjudication_error:
                diagnostic_repair_modes.append(
                    f"candidate_adjudication:error:{type(adjudication_error).__name__}"
                )
                logger.warning(
                    "[diag] stage2 candidate adjudication failed: %s",
                    adjudication_error,
                )
        logger.info(
            "[diag] stage2 parsed type=%s, len=%s, mode=%s",
            type(proposals).__name__,
            len(proposals),
            parse_mode,
        )
        if parse_mode == "unparsed" and response:
            try:
                dump_path = project_root / "data" / "logs" / "stage2_unparsed_dump.txt"
                with dump_path.open("a", encoding="utf-8") as handle:
                    handle.write(
                        f"\n=== {datetime.now().isoformat()} mode={parse_mode} "
                        f"len={len(response)} ===\n{response}\n"
                    )
            except Exception:
                pass

        if not proposals and getattr(llm, "collaboration_enabled", False) is True:
            audited_response = await llm.audit_empty_proposals(prompt, round_id)
            if audited_response:
                audited_proposals, audited_mode = extract_stage2_proposal_array(audited_response)
                diagnostic_repair_modes.append("k3_empty_candidate_audit:" + audited_mode)
                await record_stage2_diagnostic(
                    "empty_candidate_audited", parse_mode=audited_mode,
                    raw_excerpt=audited_response[:8000], reason="K3.1 independent source-based omission audit",
                )
                if audited_proposals:
                    proposals, parse_mode = audited_proposals, audited_mode

        # 清洗数据（同时过滤黑名单）
        cleaned = []
        blacklisted_tickers = {canonical_proposal_ticker(ticker) for ticker in blacklist}
        cleaning_rejections: Dict[str, int] = {}
        ticker_rewrites: Dict[str, str] = {}

        def reject_cleaning(code: str) -> None:
            cleaning_rejections[code] = cleaning_rejections.get(code, 0) + 1

        for p in proposals:
            if not isinstance(p, dict):
                reject_cleaning("not_object")
                continue
            raw_ticker = str(p.get('ticker', '')).strip().upper()
            ticker = canonical_proposal_ticker(raw_ticker)
            direction = str(p.get("direction") or "").strip().lower()
            evidence, evidence_rejection = normalize_stage2_evidence(
                p.get("evidence")
            )
            if evidence_rejection:
                reject_cleaning(evidence_rejection)
                continue
            thesis = build_proposal_thesis(p | {"evidence": evidence})
            if direction not in {"long", "short"}:
                reject_cleaning("missing_explicit_direction")
                continue
            if not evidence or not str(thesis).strip():
                reject_cleaning("insufficient_structured_evidence")
                continue
            if ticker is None:
                reject_cleaning("unsupported_ticker")
                continue
            if ticker in blacklisted_tickers:
                logger.warning(f"Filtered blacklisted ticker: {ticker}")
                reject_cleaning("blacklist")
                continue
            try:
                cleaned_proposal = {
                    'ticker': ticker,
                    'security_name': str(p.get('security_name') or '').strip(),
                    'direction': direction,
                    'target_position': float(p.get('target_position', 0.1)),
                    'stop_loss': float(p.get('stop_loss', 5.0)),
                    'take_profit': float(p.get('take_profit', 15.0)),
                    'confidence': float(p.get('confidence', 0.6)),
                    'thesis': thesis,
                    'sector': p.get('sector', '未知'),
                    'holding_period_reason': str(p.get('holding_period_reason') or '')[:200],
                    'evidence': evidence,
                    'resolved_rejection': str(p.get('resolved_rejection') or '')[:300],
                    'evidence_delta': str(p.get('evidence_delta') or '')[:500],
                    'reject_if': str(p.get('reject_if') or '')[:500],
                }
            except (TypeError, ValueError):
                reject_cleaning("invalid_numeric_field")
                continue
            cleaned_proposal['holding_period'] = normalize_proposal_holding_period(
                cleaned_proposal | {'holding_period': p.get('holding_period')}, topic
            )
            if raw_ticker != ticker:
                ticker_rewrites[raw_ticker] = ticker
            cleaned.append(cleaned_proposal)

        logger.info(
            f"[diag] stage2 cleaned={len(cleaned)}; rejections={cleaning_rejections}"
        )
        if not cleaned:
            logger.warning(f"[diag] stage2 produced 0 proposals. Raw response (first 500): {(response or '')[:500]}")
        for p in cleaned:
            print(f"      {p['ticker']} | {p['direction']} | {p['holding_period']}天 | 置信度: {p['confidence']:.0%} | {p['thesis'][:30]}")

        if not cleaned:
            print("   ⚠️ 本轮没有得到有证据支持的提案；不注入预设标的")

        await record_stage2_diagnostic(
            (
                "proposals_recovered"
                if cleaned and diagnostic_repair_modes
                else ("proposals_ready" if cleaned else "empty_after_adjudication")
            ),
            parse_mode=parse_mode,
            raw_excerpt=str(response or "")[:8000],
            reason=(
                f"cleaned={len(cleaned)}; "
                f"cleaning_rejections={json.dumps(cleaning_rejections, ensure_ascii=False)}; "
                f"ticker_rewrites={json.dumps(ticker_rewrites, sort_keys=True)}; "
                "candidate_source_coverage="
                f"{json.dumps(candidate_source_coverage, ensure_ascii=False, sort_keys=True)}"
            ),
        )
        return cleaned

    except asyncio.TimeoutError:
        print(f"   ⏰ 超时")
        await record_stage2_diagnostic(
            "timeout",
            reason="阶段2主LLM调用超过600秒",
        )
        return []
    except Exception as e:
        print(f"   ❌ 错误: {str(e)[:80]}")
        await record_stage2_diagnostic(
            "error",
            reason=f"{type(e).__name__}: {str(e)[:1000]}",
        )
        return []


def parse_committee_vote(text: str) -> Dict:
    """Parse a loose committee vote into a small structured signal."""
    # Transport/stage failures retain diagnostic JSON for audit. That JSON is
    # not a completed vote, even if a permissive parser can extract it.
    if str(text or "").lstrip().startswith("[committee_task_absent]"):
        return {
            "direction": "hold", "confidence": None, "position": None,
            "risk_flags": [], "invalid_if": "", "key_evidence": [],
            "is_valid": False, "parse_mode": "task_absent",
        }
    parsed_json = _safe_parse_json(str(text or ""), None)
    if isinstance(parsed_json, dict):
        raw_direction = (
            parsed_json.get("direction")
            or parsed_json.get("vote")
            or parsed_json.get("action")
            or parsed_json.get("decision")
        )
        direction_text = str(raw_direction or "").strip().lower()
        is_valid = any(
            word in direction_text
            for word in (
                "long", "buy", "买入", "看多", "做多",
                "short", "sell", "卖出", "看空", "做空",
                "hold", "defer", "neutral", "观望", "暂缓", "不建议", "反对", "拒绝",
                "abstain", "弃权", "超出能力圈",
            )
        )
        direction = normalize_vote_direction(
            raw_direction
        )
        confidence = parse_ratio_value(parsed_json.get("confidence"))
        position_value = parsed_json.get("position")
        if position_value in (None, ""):
            position_value = parsed_json.get("target_position")
        position = parse_ratio_value(position_value)
        risk_flags = parsed_json.get("risk_flags") or parsed_json.get("risks") or []
        if isinstance(risk_flags, str):
            risk_flags = [risk_flags]
        key_evidence = parsed_json.get("key_evidence") or parsed_json.get("evidence") or []
        if isinstance(key_evidence, str):
            key_evidence = [key_evidence]
        return {
            "direction": direction,
            "confidence": confidence,
            "position": position,
            "risk_flags": [str(flag)[:80] for flag in risk_flags[:5]] if isinstance(risk_flags, list) else [],
            "invalid_if": str(parsed_json.get("invalid_if") or parsed_json.get("reject_if") or "")[:240],
            "key_evidence": (
                [str(item)[:240] for item in key_evidence[:5] if str(item).strip()]
                if isinstance(key_evidence, list)
                else []
            ),
            "is_valid": is_valid,
            "parse_mode": "structured_json" if is_valid else "invalid_json_direction",
        }

    value = str(text or "").lower()
    if not value:
        return {
            "direction": "hold",
            "confidence": None,
            "position": None,
            "risk_flags": [],
            "invalid_if": "",
            "key_evidence": [],
            "is_valid": False,
            "parse_mode": "empty",
        }

    has_abstain = any(word in value for word in ("abstain", "弃权", "超出能力圈"))
    has_sell = any(word in value for word in ("卖出", "看空", "做空", "short", "sell"))
    has_hold = any(word in value for word in ("观望", "暂缓", "不建议", "反对", "拒绝", "hold", "defer"))
    has_buy = any(word in value for word in ("买入", "看多", "做多", "long", "buy"))

    if has_abstain:
        direction = "abstain"
    elif has_sell:
        direction = "short"
    elif has_hold and not has_buy:
        direction = "hold"
    elif has_buy:
        direction = "long"
    else:
        direction = "hold"

    confidence = None
    confidence_match = re.search(r"(?:置信度|confidence)\s*[:：]?\s*(\d+(?:\.\d+)?)\s*%?", value)
    if confidence_match:
        confidence = parse_ratio_value(confidence_match.group(1))

    position = None
    position_match = re.search(r"(?:仓位|position)\s*[:：]?\s*(\d+(?:\.\d+)?)\s*%?", value)
    if position_match:
        position = parse_ratio_value(position_match.group(1))

    return {
        "direction": direction,
        "confidence": confidence,
        "position": position,
        "risk_flags": [],
        "invalid_if": "",
        "key_evidence": [],
        "is_valid": bool(has_abstain or has_sell or has_hold or has_buy),
        "parse_mode": (
            "natural_language"
            if (has_abstain or has_sell or has_hold or has_buy)
            else "unparsed"
        ),
    }


def parse_strict_committee_vote(text: str) -> Dict[str, Any]:
    """Validate the final-vote wire format without changing legacy parsers."""
    parsed = parse_committee_vote(text)
    if parsed.get("parse_mode") == "task_absent":
        return {
            **parsed, "schema_valid": False,
            "schema_error": "committee_task_absent", "parse_mode": "schema_invalid",
        }
    raw_text = str(text or "").strip()
    payload = None
    if raw_text:
        try:
            payload = json.loads(raw_text)
        except (TypeError, ValueError, json.JSONDecodeError):
            # The final-vote wire contract is one JSON object. Legacy prose
            # parsing remains available via parse_committee_vote; malformed
            # final votes take the existing explicit repair/retry path.
            payload = None

    reason = ""
    required = {
        "direction",
        "confidence",
        "position",
        "key_evidence",
        "risk_flags",
        "invalid_if",
    }
    if not isinstance(payload, dict):
        reason = "not_a_single_json_object"
    elif not required.issubset(payload):
        reason = "missing_required_fields"
    elif str(payload.get("direction") or "").strip().lower() not in {
        "long",
        "short",
        "hold",
        "abstain",
    }:
        reason = "invalid_direction_enum"
    elif isinstance(payload.get("confidence"), bool) or not isinstance(
        payload.get("confidence"),
        (int, float),
    ):
        reason = "confidence_not_number"
    elif isinstance(payload.get("position"), bool) or not isinstance(
        payload.get("position"),
        (int, float),
    ):
        reason = "position_not_number"
    elif not isinstance(payload.get("key_evidence"), list):
        reason = "key_evidence_not_array"
    elif not isinstance(payload.get("risk_flags"), list):
        reason = "risk_flags_not_array"
    elif not isinstance(payload.get("invalid_if"), str):
        reason = "invalid_if_not_string"
    elif not 0.0 <= float(payload["confidence"]) <= 1.0:
        reason = "confidence_out_of_range"
    elif not 0.0 <= float(payload["position"]) <= 1.0:
        reason = "position_out_of_range"

    schema_valid = not reason and bool(parsed.get("is_valid"))
    if schema_valid and unconfigured_account_gate_claims(payload):
        reason = "unconfigured_account_execution_gate"
        schema_valid = False
    return {
        **parsed,
        "is_valid": schema_valid,
        "schema_valid": schema_valid,
        "schema_error": reason,
        "parse_mode": (
            "structured_json" if schema_valid else "schema_invalid"
        ),
    }


def enforce_strict_committee_vote_results(
    results: List[str],
    audit: Dict[str, Any],
    labels: List[str],
    *,
    stage: str,
) -> tuple[List[str], Dict[str, Any]]:
    """Turn schema-invalid final responses into explicit absences.

    Raw responses remain untouched in ``committee_turns``. Only the aggregation
    input is replaced, so an invalid payload can never silently become HOLD.
    """
    strict_results = list(results)
    schema_errors: List[Dict[str, str]] = []
    for index, result in enumerate(results):
        parsed = parse_strict_committee_vote(result)
        if parsed.get("schema_valid"):
            continue
        label = labels[index] if index < len(labels) else f"vote_{index + 1}"
        reason = str(parsed.get("schema_error") or "schema_validation_failed")
        schema_errors.append({"label": label, "reason": reason})
        strict_results[index] = (
            f"[committee_task_absent] stage={stage} role={label} "
            f"reason=schema_invalid schema_error={reason}"
        )
    return strict_results, {
        **audit,
        "schema_invalid_count": len(schema_errors),
        "schema_invalid_tasks": schema_errors,
    }


def normalize_vote_direction(value: Any) -> str:
    """Normalize structured or natural-language vote direction."""
    text = str(value or "").strip().lower()
    if any(word in text for word in ("abstain", "弃权", "超出能力圈")):
        return "abstain"
    if any(word in text for word in ("short", "sell", "卖出", "看空", "做空")):
        return "short"
    if any(word in text for word in ("long", "buy", "买入", "看多", "做多")):
        return "long"
    return "hold"


def committee_role_weight(
    role: Any,
    sector: str,
    topic: str,
    base_weight: float,
) -> float:
    """Reduce out-of-domain analyst votes without silencing their critique."""
    role_value = str(getattr(role, "value", role) or "").lower()
    if role_value not in {"tmt_analyst", "consumer_analyst", "cycle_analyst"}:
        return float(base_weight)

    context = f"{sector or ''} {topic or ''}".lower()
    domain_keywords = {
        "tmt_analyst": (
            "ai", "tmt", "科技", "半导体", "芯片", "软件", "云计算",
            "计算机", "通信", "电子", "互联网", "智能化", "机器人",
        ),
        "consumer_analyst": (
            "消费", "食品", "饮料", "白酒", "乳制品", "餐饮", "家电",
            "免税", "零售", "医药", "医疗", "器械", "服务", "旅游",
        ),
        "cycle_analyst": (
            "周期", "有色", "金属", "化工", "煤炭", "钢铁", "地产",
            "工程机械", "汽车", "电池", "新能源", "光伏", "制造", "材料",
        ),
    }
    matched_roles = {
        domain_role
        for domain_role, keywords in domain_keywords.items()
        if any(keyword in context for keyword in keywords)
    }
    if role_value in matched_roles:
        return float(base_weight)
    if matched_roles:
        return round(float(base_weight) * 0.25, 4)
    return round(float(base_weight) * 0.50, 4)


COMMITTEE_DECISION_BOUNDARIES = """
【委员会口径硬约束】
- daily_prices、历史prediction价格、artifact价格只用于历史评估；当前模拟成交会在执行时重新取实时行情。因此历史日线覆盖不足不能单独构成当前买入/卖出的否决理由。
- 历史同类预测胜率只作为置信度先验，不能单独把有当前可追溯证据、可证伪逻辑、明确止损和期限的提案否决为HOLD。
- 当议题标记“空仓资金部署”时，当前组合没有行业相关性或已有科技仓位；不得虚构存量暴露作为否决理由。
- 必须区分“事实反证”与“尚未取得数据”。前者可投HOLD/SHORT；后者写入补证队列，但不能伪称事实已经证伪。
- 非本角色能力圈且没有独立新增证据时投abstain，不得用HOLD代替弃权。abstain参与出席法定人数，但不计入方向票。
- 风险控制使用标的筛选、分散、仓位上限、止损止盈和期限。缺少合格机会时可以HOLD；投入目标不能代替单标的风险预算。
- 比较按当前预算投资此标的与继续持币、保留现仓的结果。指出哪一条证据足以改变这个选择，以及应在什么披露或价格条件出现后复核。
""".strip()


def portfolio_choice_context(assets, as_of):
    """Bound the research view to observed cash and holdings, including incomplete valuations."""
    if not isinstance(assets, dict) or not isinstance(assets.get('positions'), dict):
        return '本轮账户快照不可用。组合比较保留未知。'
    positions = assets['positions']
    holdings = [{'ticker': ticker, 'shares': position.get('shares')} for ticker, position in sorted(positions.items())]
    snapshot = {'as_of': as_of, 'cash': assets.get('cash'), 'holdings': holdings[:20],
                'holding_count': len(holdings), 'valuation_complete': bool(assets.get('valuation_complete')),
                'total_assets': assets.get('total_assets') if assets.get('valuation_complete') else None}
    return ('【本轮账户与投资选择】' + json.dumps(snapshot, ensure_ascii=False) +
            '\n把拟议行动与持币、保留现仓比较。说明扣费后优势所依赖的事实、反证及下一次可核验的时点。')


def format_security_snapshot(snapshot: Dict[str, Any]) -> List[str]:
    """Render quote-service size/liquidity/IOPV fields; absent fields are omitted."""
    if not snapshot:
        return []

    def yi(value):
        return f"{value / 1e8:.2f}亿元" if isinstance(value, (int, float)) else None

    facts = []
    if snapshot.get("security_type") == "etf":
        if yi(snapshot.get("market_value_yuan")):
            shares = snapshot.get("fund_shares")
            share_text = f"，场内份额{shares / 1e8:.2f}亿份" if isinstance(shares, (int, float)) else ""
            facts.append(f"场内规模约{yi(snapshot['market_value_yuan'])}（份额×现价{share_text}）")
        if snapshot.get("iopv") is not None:
            premium = snapshot.get("premium_pct")
            premium_text = f"，折溢价{premium:+.2f}%" if isinstance(premium, (int, float)) else ""
            facts.append(f"IOPV {snapshot['iopv']:.4f}{premium_text}")
        if snapshot.get("previous_nav") is not None:
            facts.append(f"上日单位净值{snapshot['previous_nav']:.4f}")
    else:
        if yi(snapshot.get("market_value_yuan")):
            facts.append(f"总市值约{yi(snapshot['market_value_yuan'])}")
        if snapshot.get("pe") is not None:
            facts.append(f"市盈率{snapshot['pe']:.2f}")
        if snapshot.get("pb") is not None:
            facts.append(f"市净率{snapshot['pb']:.2f}")
    if yi(snapshot.get("turnover_yuan")):
        rate = snapshot.get("turnover_rate_pct")
        rate_text = f"，换手率{rate:.2f}%" if isinstance(rate, (int, float)) else ""
        facts.append(f"当日截至报价时累计成交额{yi(snapshot['turnover_yuan'])}{rate_text}")
    if isinstance(snapshot.get("change_pct"), (int, float)):
        facts.append(f"当日涨跌幅{snapshot['change_pct']:+.2f}%")
    if not facts:
        return []
    return [
        f"- 行情快照（{snapshot.get('source') or 'N/A'}；quoted_at={snapshot.get('quoted_at') or 'N/A'}）："
        + "；".join(facts) + "。",
        "- 以上规模/流动性/IOPV/估值字段来自行情服务实测，可直接用于流动性、折溢价与退出成本核验，"
        "不需再要求网页补证；它们只说明交易条件，不构成方向性证据。",
    ]


def format_committee_market_reference(proposal: Dict[str, Any]) -> str:
    """Render the pre-committee quote and the proposal's implied risk/reward."""
    def pct(value: Any, default: float) -> float:
        try:
            number = abs(float(value))
        except (TypeError, ValueError):
            return default
        if number <= 0:
            return default
        return number * 100 if number < 1 else number

    take_profit = pct(proposal.get("take_profit"), 15.0)
    stop_loss = pct(proposal.get("stop_loss"), 5.0)
    reward_risk = take_profit / stop_loss
    quote = proposal.get("screening_quote") or {}
    price = float(quote.get("price") or 0.0)
    lines = ["【投委会前行情参考（统一行情服务取得，非模型记忆）】"]
    if price > 0:
        label = {
            "realtime": "实时现价",
            "session_close": "闭市参考价",
            "session_pause": "午间休市参考价",
        }.get(str(quote.get("valuation_kind") or "realtime"), "参考价")
        lines.append(
            f"- 参考价: {price:.4f}元（{label}；source={quote.get('source') or 'N/A'}；"
            f"quoted_at={quote.get('quoted_at') or 'N/A'}）"
        )
        lines.append(
            f"- 提案止盈+{take_profit:.1f}% → 约{price * (1 + take_profit / 100):.4f}元；"
            f"止损-{stop_loss:.1f}% → 约{price * (1 - stop_loss / 100):.4f}元；"
            f"赔率(止盈/止损)={reward_risk:.2f}"
        )
        max_quote = float(quote.get("max_executable_quote") or 0.0)
        if max_quote > 0:
            lines.append(f"- 已通过整手可行性筛选（整手可执行上限{max_quote:.4f}元）。")
        snapshot_lines = format_security_snapshot(quote.get("snapshot") or {})
        if snapshot_lines:
            lines.extend(snapshot_lines)
        fund_identity = quote.get("fund_identity") or {}
        if fund_identity and fund_identity.get("ticker") == proposal.get("ticker"):
            lines.append(
                f"- 已核对基金身份: {fund_identity['fund_name']}，跟踪标的为"
                f"{fund_identity['tracked_index']}（{fund_identity['source_url']}，"
                f"抓取于{fund_identity['captured_at']}，发布时间未知，仅用于身份和指数归属核对）。"
            )
    else:
        lines.append("- 本轮未取得筛选参考价（行情源暂不可用或非多头提案）。")
        lines.append(
            f"- 提案止盈+{take_profit:.1f}% / 止损-{stop_loss:.1f}%，"
            f"赔率(止盈/止损)={reward_risk:.2f}，按百分比口径评估风险收益比。"
        )
    lines.append(
        "- 成交前执行器会重新获取实时行情并重过整手、价格新鲜度和风控硬门；"
        "买不起一手或行情不可用会在执行阶段被拒绝。因此“缺实时报价/无法计算风险收益比/"
        "整手不可验证”属于执行环节校验项，不是事实反证，不能单独构成HOLD理由。"
        "PE/PB、成交额等未提供字段是待补证缺口，只有构成决定性反证时才可作为HOLD依据。"
    )
    return "\n".join(lines)


def parse_ratio_value(value: Any) -> Optional[float]:
    """Parse percentages or decimal ratios into [0, 1]."""
    if value in (None, ""):
        return None
    if isinstance(value, (int, float)):
        number = float(value)
    else:
        match = re.search(r"-?\d+(?:\.\d+)?", str(value))
        if not match:
            return None
        number = float(match.group(0))
    if number > 1:
        number /= 100
    return max(0.0, min(1.0, number))


def proposal_priority_score(proposal: Dict) -> float:
    """Score how much deliberation a proposal deserves."""
    confidence = float(proposal.get("confidence", 0.5) or 0.5)
    position = float(proposal.get("target_position", 0.0) or 0.0)
    thesis = str(proposal.get("thesis", "") or "")
    ticker = str(proposal.get("ticker", "") or "")
    score = confidence * 0.45 + min(position, 0.25) * 1.2
    score += min(len(thesis) / 1200, 0.2)
    if not is_substitute_etf(ticker):
        score += 0.12
    if "证据:" in thesis or "事实:" in thesis:
        score += 0.08
    if "否决条件:" in thesis:
        score += 0.05
    return round(score, 4)


def is_substitute_etf(ticker: str) -> bool:
    return is_etf_ticker(ticker)


def choose_review_depth(proposal: Dict) -> str:
    """Choose review depth by impact and evidence quality, not by token budget."""
    score = proposal_priority_score(proposal)
    confidence = float(proposal.get("confidence", 0.5) or 0.5)
    if score >= 0.58 or confidence >= 0.72:
        return "full"
    if score >= 0.42 or confidence >= 0.55:
        return "focused"
    return "light"


def select_committee_proposals(proposals: List[Dict], limit: int = 3) -> List[Dict]:
    """Discuss the strongest proposals first, preserving all proposal details."""
    ranked = sorted(
        proposals,
        key=lambda item: (proposal_priority_score(item), float(item.get("confidence", 0.0) or 0.0)),
        reverse=True,
    )
    return ranked[:limit]


def build_balanced_vote_context(
    proposal: Dict[str, Any],
    round1_items: List[tuple[str, str]],
    debate_items: List[tuple[str, str]],
    revision_items: List[tuple[str, str]],
    max_chars: int,
) -> str:
    """Keep every deliberation stage visible inside the bounded vote context."""
    total_budget = max(1200, int(max_chars or 0))
    thesis = str(proposal.get("thesis") or "")
    proposal_text = (
        f"【原提案】{proposal.get('ticker', '')} {proposal.get('direction', '')} | "
        f"置信度={float(proposal.get('confidence') or 0.0):.0%} | "
        f"目标仓位={float(proposal.get('target_position') or 0.0):.1%}\n"
        f"{thesis}"
    )
    proposal_budget = min(max(400, total_budget // 8), 1000)
    market_text = format_committee_market_reference(proposal)
    remaining = max(600, total_budget - proposal_budget - len(market_text) - 14)
    stage_specs = (
        ("第一轮独立分析", round1_items, 0.40),
        ("第二轮交叉质疑", debate_items, 0.30),
        ("第三轮反事实修正", revision_items, 0.30),
    )
    sections = [proposal_text[:proposal_budget], market_text]
    for label, items, share in stage_specs:
        if not items:
            continue
        stage_budget = max(200, int(remaining * share))
        label_cost = len(label) + 4
        item_label_cost = sum(len(str(name)) + 4 for name, _ in items)
        per_item = max(
            1,
            (stage_budget - label_cost - item_label_cost - len(items)) // len(items),
        )
        rendered = [
            f"[{name}] {str(result or '')[:per_item]}"
            for name, result in items
        ]
        sections.append((f"【{label}】\n" + "\n".join(rendered))[:stage_budget])
    return "\n\n".join(sections)[:total_budget]


def build_structured_vote_prompt(ticker: str, role_view: str, context: str, learned_context: str) -> str:
    """Ask each committee role for a machine-readable vote."""
    return f"""
基于以下讨论，对 {ticker} 从{role_view}给出最终投票。

讨论摘要：
{context}
{learned_context}

只输出JSON对象，不要Markdown，不要解释。字段：
{{
  "direction": "long/short/hold/abstain",
  "confidence": 0.0,
  "position": 0.0,
  "key_evidence": ["最关键证据1", "最关键证据2"],
  "risk_flags": ["主要风险1", "主要风险2"],
  "invalid_if": "什么情况会推翻该判断"
}}

约束：
- 证据不足或反证更强时 direction 必须是 hold，position 必须是 0。
- 若该标的超出本角色能力圈且没有独立新增证据，direction 必须是 abstain，position 必须是 0；不得用hold代替弃权。
- 组合配置目标与本次单标的预算分开。比较持仓风险与现金机会成本；没有合格机会可以hold，不得为了投入率放大仓位。
- 若已有可追溯事实、可证伪逻辑、明确止损/期限且预期收益风险比不低于0.8，应在风险预算内投long/short，而不是因存在一般性风险自动hold。
- 若投hold，key_evidence必须写清仍缺少的决定性证据或尚未消除的反证，invalid_if必须写下一次可转为long/short的具体条件。
- confidence 用0到1小数，position 用0到1小数。
{COMMITTEE_DECISION_BOUNDARIES}
{format_runtime_execution_policy()}
""".strip()


def build_persisted_committee_evidence_context(
    proposal: Dict[str, Any],
    *,
    round_id: str | None = None,
) -> str:
    """Render only the evidence already persisted by the research stage.

    Committee analysis must challenge the durable research record. Launching
    fresh per-role searches here both loses round lineage and makes the role
    deadline include a shared Spider queue.
    """

    def render_items(value: Any) -> str:
        if isinstance(value, str):
            parsed = _safe_parse_json(value, default=None)
            if isinstance(parsed, list):
                value = parsed
        if isinstance(value, (list, tuple)):
            items = [str(item).strip() for item in value if str(item).strip()]
            return "；".join(items) if items else "未提供"
        return str(value or "").strip() or "未提供"

    return (
        "【本轮持久化提案证据（只能审计、交叉质疑，不得补造事实）】\n"
        f"- round_id: {round_id or proposal.get('round_id') or 'N/A'}\n"
        f"- 研究时点: {datetime.now().astimezone().date().isoformat()}\n"
        "- 时效核验: 抓取时间不是发布时间；历史宏观状态不得从模型记忆冒充当前事实。"
        "逐项核对证据日期，区分历史背景、当前事实和待补证缺口。\n"
        f"- ticker: {proposal.get('ticker') or 'N/A'}\n"
        f"- direction/confidence/target: "
        f"{proposal.get('direction') or 'N/A'} / "
        f"{proposal.get('confidence') if proposal.get('confidence') is not None else 'N/A'} / "
        f"{proposal.get('target_position') if proposal.get('target_position') is not None else 'N/A'}\n"
        f"- thesis: {render_items(proposal.get('thesis'))}\n"
        f"- evidence: {render_items(proposal.get('evidence'))}\n"
        f"- evidence_delta: {render_items(proposal.get('evidence_delta'))}\n"
        f"- resolved_rejection: {render_items(proposal.get('resolved_rejection'))}\n"
        f"- reject_if: {render_items(proposal.get('reject_if'))}\n"
        "资料已由本轮主研究阶段联网取得并按 round_id 持久化。"
        "此处不得另发不可追溯搜索；证据不足必须明确指出缺口并保持HOLD/弃权。"
    )


class CommitteeDecisionPersistenceError(RuntimeError):
    """A completed vote could not be durably linked to its research round."""


async def committee_think_from_persisted_evidence(
    agent: Any,
    *,
    task: str,
    proposal: Dict[str, Any],
    discussion_context: str,
    temperature: float,
    max_tokens: int,
    round_id: str | None = None,
) -> str:
    """Run one independent committee analysis on durable round evidence."""
    evidence_context = build_persisted_committee_evidence_context(
        proposal,
        round_id=round_id,
    )
    return await agent.think(
        task=f"{task}\n\n{evidence_context}",
        context=discussion_context,
        temperature=temperature,
        max_tokens=max_tokens,
        use_memory=False,
    )


async def collect_committee_results(
    tasks: List[tuple[str, Awaitable[str]]],
    *,
    timeout_seconds: float,
    stage: str,
    max_concurrency: int | None = None,
) -> tuple[List[str], Dict[str, Any]]:
    """Collect concurrent committee work with an independent task deadline.

    Completed results survive a slow peer. Timed-out/error roles become
    explicit, non-directional absences and therefore cannot count as HOLD.
    """
    timeout = max(0.001, float(timeout_seconds))
    concurrency = max(1, int(max_concurrency or len(tasks) or 1))
    limiter = asyncio.Semaphore(concurrency)

    async def run_one(label: str, awaitable: Awaitable[str]) -> tuple[str, Dict[str, Any]]:
        async with limiter:
            started = asyncio.get_running_loop().time()
            status = "completed"
            error = ""
            try:
                value = await asyncio.wait_for(awaitable, timeout=timeout)
                result = str(value or "")
            except asyncio.TimeoutError:
                status = "timeout"
                error = f"timeout_after_{timeout:g}s"
                result = (
                    f"[committee_task_absent] stage={stage} role={label} "
                    f"reason=timeout timeout_seconds={timeout:g}"
                )
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                status = "error"
                error = f"{type(exc).__name__}: {str(exc)[:160]}"
                result = (
                    f"[committee_task_absent] stage={stage} role={label} "
                    f"reason=error error_type={type(exc).__name__}"
                )
            elapsed = asyncio.get_running_loop().time() - started
        return result, {
            "label": str(label),
            "status": status,
            "elapsed_seconds": round(elapsed, 3),
            "error": error,
        }

    collected = await asyncio.gather(*[
        run_one(label, awaitable) for label, awaitable in tasks
    ])
    results = [item[0] for item in collected]
    task_audit = [item[1] for item in collected]
    audit = {
        "stage": str(stage),
        "timeout_seconds": timeout,
        "max_concurrency": concurrency,
        "task_count": len(task_audit),
        "completed_count": sum(item["status"] == "completed" for item in task_audit),
        "timeout_count": sum(item["status"] == "timeout" for item in task_audit),
        "error_count": sum(item["status"] == "error" for item in task_audit),
        "absent_labels": [
            item["label"] for item in task_audit if item["status"] != "completed"
        ],
        "tasks": task_audit,
    }
    if audit["timeout_count"] or audit["error_count"]:
        logger.warning(
            "Committee stage %s preserved %s/%s results; timeout=%s error=%s absent=%s",
            stage,
            audit["completed_count"],
            audit["task_count"],
            audit["timeout_count"],
            audit["error_count"],
            audit["absent_labels"],
        )
    return results, audit


async def execute_durable_committee_stage(
    task_specs: List[Dict[str, Any]],
    *,
    timeout_seconds: float,
    stage: str,
    max_concurrency: int,
    meeting_store: Any = None,
    meeting_id: str | None = None,
    prompt_version: str = "committee_roundtable_v1",
    parse_output: Callable[[str], Dict[str, Any]] | None = None,
) -> tuple[List[str], Dict[str, Any]]:
    """Execute or resume one bounded committee DAG stage.

    ``task_specs`` contain factories rather than already-created coroutines so
    a completed checkpoint can be reused without leaking un-awaited work.
    Every durable task gets its own opaque session id; model calls remain
    stateless, while the database retains the task/turn lifecycle and raw text.
    """
    from sovereign_hall.services.committee_meeting_store import (
        committee_content_hash,
    )

    timeout = max(0.001, float(timeout_seconds))
    concurrency = max(1, int(max_concurrency or 1))
    limiter = asyncio.Semaphore(concurrency)
    prepared: List[Dict[str, Any]] = []
    cached_count = 0

    for index, raw_spec in enumerate(task_specs):
        spec = dict(raw_spec)
        label = str(spec.get("label") or f"task_{index + 1}")
        input_material = spec.get("input_material")
        if input_material is None:
            input_material = label
        input_hash = committee_content_hash({
            "input": spec.get("input_hash") or input_material,
            "model": str(spec.get("model") or ""),
            "provider": str(spec.get("provider") or ""),
            "profile": str(spec.get("profile") or ""),
            "base_url": str(spec.get("base_url") or ""),
            "prompt_version": prompt_version,
        })
        attempt = int(spec.get("attempt") or 0)
        cached = None
        if meeting_store is not None and meeting_id:
            cached = await meeting_store.load_task(
                meeting_id=meeting_id,
                stage=stage,
                seat_label=label,
                input_hash=input_hash,
                attempt=attempt,
            )
        if cached is not None:
            cached_count += 1
        prepared.append(
            {
                **spec,
                "label": label,
                "input_hash": input_hash,
                "attempt": attempt,
                "cached": cached,
            }
        )

    async def run_one(spec: Dict[str, Any]) -> tuple[str, Dict[str, Any]]:
        label = spec["label"]
        cached = spec.get("cached")
        if cached is not None:
            return str(cached.get("raw_output") or ""), {
                "label": label,
                "status": str(cached.get("status") or "completed"),
                "elapsed_seconds": float(cached.get("elapsed_seconds") or 0.0),
                "error": str(cached.get("error") or ""),
                "task_id": str(cached.get("task_id") or ""),
                "session_id": str(cached.get("session_id") or ""),
                "checkpoint_resumed": True,
                "parse_mode": str(cached.get("parse_mode") or ""),
            }

        session_id = new_id("committee_session")
        task_id = ""
        if meeting_store is not None and meeting_id:
            task_id = await meeting_store.begin_task(
                meeting_id=meeting_id,
                stage=stage,
                seat_role=str(spec.get("seat_role") or label),
                seat_label=label,
                session_id=session_id,
                input_hash=spec["input_hash"],
                prompt_version=prompt_version,
                model=str(spec.get("model") or ""),
                provider=str(spec.get("provider") or ""),
                attempt=int(spec.get("attempt") or 0),
            )

        async with limiter:
            started = asyncio.get_running_loop().time()
            status = "completed"
            error = ""
            try:
                factory = spec.get("factory")
                if not callable(factory):
                    raise TypeError(f"committee task {label} has no callable factory")
                value = await asyncio.wait_for(factory(), timeout=timeout)
                result = str(value or "")
            except asyncio.TimeoutError:
                status = "timeout"
                error = f"timeout_after_{timeout:g}s"
                result = (
                    f"[committee_task_absent] stage={stage} role={label} "
                    f"reason=timeout timeout_seconds={timeout:g}"
                )
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                status = "error"
                error = f"{type(exc).__name__}: {str(exc)[:160]}"
                result = (
                    f"[committee_task_absent] stage={stage} role={label} "
                    f"reason=error error_type={type(exc).__name__}"
                )
            elapsed = asyncio.get_running_loop().time() - started

        parsed_output: Dict[str, Any] = {}
        parse_mode = ""
        if parse_output is not None:
            try:
                parsed_output = parse_output(result) or {}
                parse_mode = str(parsed_output.get("parse_mode") or "unknown")
            except Exception as exc:
                parsed_output = {
                    "is_valid": False,
                    "parse_mode": "parser_error",
                    "error": f"{type(exc).__name__}: {str(exc)[:160]}",
                }
                parse_mode = "parser_error"

        if meeting_store is not None and meeting_id:
            await meeting_store.finish_task(
                task_id=task_id,
                meeting_id=meeting_id,
                stage=stage,
                seat_label=label,
                status=status,
                raw_output=result,
                parsed_output=parsed_output,
                parse_mode=parse_mode,
                error=error,
                elapsed_seconds=elapsed,
                token_usage={
                    "input_chars": len(str(spec.get("input_material") or "")),
                    "output_chars": len(result),
                },
            )
        return result, {
            "label": label,
            "status": status,
            "elapsed_seconds": round(elapsed, 3),
            "error": error,
            "task_id": task_id,
            "session_id": session_id,
            "checkpoint_resumed": False,
            "parse_mode": parse_mode,
        }

    collected = await asyncio.gather(*(run_one(spec) for spec in prepared))
    results = [item[0] for item in collected]
    task_audit = [item[1] for item in collected]
    audit = {
        "stage": str(stage),
        "meeting_id": meeting_id,
        "prompt_version": prompt_version,
        "timeout_seconds": timeout,
        "max_concurrency": concurrency,
        "task_count": len(task_audit),
        "completed_count": sum(item["status"] == "completed" for item in task_audit),
        "timeout_count": sum(item["status"] == "timeout" for item in task_audit),
        "error_count": sum(item["status"] == "error" for item in task_audit),
        "checkpoint_resumed_count": cached_count,
        "absent_labels": [
            item["label"] for item in task_audit if item["status"] != "completed"
        ],
        "tasks": task_audit,
    }
    if audit["timeout_count"] or audit["error_count"]:
        logger.warning(
            "Durable committee stage %s preserved %s/%s results; "
            "timeout=%s error=%s resumed=%s",
            stage,
            audit["completed_count"],
            audit["task_count"],
            audit["timeout_count"],
            audit["error_count"],
            cached_count,
        )
    return results, audit


def merge_committee_retry_results(
    results: List[str],
    audit: Dict[str, Any],
    retry_labels: List[str],
    retry_results: List[str],
    retry_audit: Dict[str, Any],
    *,
    stage: str,
) -> tuple[List[str], Dict[str, Any]]:
    """Merge one durable retry without overwriting completed first attempts."""
    merged_results = list(results)
    merged_tasks = [dict(item) for item in (audit.get("tasks") or [])]
    index_by_label = {
        str(item.get("label") or ""): index
        for index, item in enumerate(merged_tasks)
    }
    recovered = 0
    for label, retry_result, retry_task in zip(
        retry_labels,
        retry_results,
        retry_audit.get("tasks") or [],
    ):
        original_index = index_by_label.get(label)
        if original_index is None:
            continue
        requires_final_vote = stage.startswith(
            ("round4_vote", "deployment_deadlock_review")
        )
        valid_retry = retry_task.get("status") == "completed" and (
            not requires_final_vote
            or parse_strict_committee_vote(retry_result).get("schema_valid")
        )
        if valid_retry:
            merged_results[original_index] = retry_result
            merged_tasks[original_index] = {
                **retry_task,
                "stage": f"{stage}_retry",
                "recovered_after_retry": True,
            }
            recovered += 1

    final_audit = {
        **audit,
        "tasks": merged_tasks,
        "completed_count": sum(
            item.get("status") == "completed" for item in merged_tasks
        ),
        "timeout_count": sum(
            item.get("status") == "timeout" for item in merged_tasks
        ),
        "error_count": sum(
            item.get("status") == "error" for item in merged_tasks
        ),
        "absent_labels": [
            str(item.get("label") or "")
            for item in merged_tasks
            if item.get("status") != "completed"
        ],
        "retry_attempted_count": len(retry_labels),
        "retry_recovered_count": recovered,
        "initial_attempt": audit,
        "retry_attempt": retry_audit,
    }
    return merged_results, final_audit


async def retry_absent_committee_results(
    results: List[str],
    audit: Dict[str, Any],
    retry_factories: List[tuple[str, Callable[[], Awaitable[str]]]],
    *,
    timeout_seconds: float,
    stage: str,
) -> tuple[List[str], Dict[str, Any]]:
    """Retry only absent roles once while preserving every completed result."""
    absent = {
        str(item.get("label") or "")
        for item in (audit.get("tasks") or [])
        if item.get("status") != "completed"
    }
    retry_specs = [
        (label, factory)
        for label, factory in retry_factories
        if label in absent
    ]
    if not retry_specs:
        return results, audit

    retry_results, retry_audit = await collect_committee_results(
        [(label, factory()) for label, factory in retry_specs],
        timeout_seconds=timeout_seconds,
        stage=f"{stage}_retry",
    )
    merged_results, final_audit = merge_committee_retry_results(
        results,
        audit,
        [label for label, _factory in retry_specs],
        retry_results,
        retry_audit,
        stage=stage,
    )
    logger.info(
        "Committee stage %s retry recovered %s/%s absent roles; final=%s/%s",
        stage,
        final_audit["retry_recovered_count"],
        len(retry_specs),
        final_audit["completed_count"],
        final_audit["task_count"],
    )
    return merged_results, final_audit


def aggregate_committee_decision(
    proposal: Dict,
    vote_results: List[str],
    vote_weights: Optional[List[float]] = None,
    vote_labels: Optional[List[str]] = None,
) -> Dict:
    """Aggregate loose text votes into the decision used by downstream systems."""
    parsed = [parse_committee_vote(vote) for vote in vote_results]
    for index, vote in enumerate(parsed):
        if vote.get("is_valid") and unconfigured_account_gate_claims(vote_results[index]):
            parsed[index] = {**vote, "is_valid": False, "parse_mode": "unconfigured_account_execution_gate"}
    weights = vote_weights or [2.0, 1.0, 1.0, 1.0, 1.0, 1.5, 1.0]
    labels = vote_labels or [f"vote_{index + 1}" for index in range(len(parsed))]
    scores = {"long": 0.0, "short": 0.0, "hold": 0.0, "abstain": 0.0}
    for index, vote in enumerate(parsed):
        if not vote.get("is_valid"):
            continue
        scores[vote["direction"]] += weights[index] if index < len(weights) else 1.0

    parsed_vote_count = sum(bool(vote.get("is_valid")) for vote in parsed)
    quorum_required = max(2, (len(parsed) * 3 + 4) // 5) if parsed else 2
    participation_quorum_met = parsed_vote_count >= quorum_required
    directional_vote_count = sum(
        bool(vote.get("is_valid")) and vote.get("direction") != "abstain"
        for vote in parsed
    )
    directional_quorum_required = min(3, quorum_required)
    directional_quorum_met = directional_vote_count >= directional_quorum_required
    quorum_met = participation_quorum_met and directional_quorum_met
    if quorum_met and scores["long"] > scores["short"] and scores["long"] > scores["hold"]:
        direction = "long"
    elif quorum_met and scores["short"] > scores["long"] and scores["short"] > scores["hold"]:
        direction = "short"
    else:
        direction = "hold"

    total_weight = sum(
        weights[index] if index < len(weights) else 1.0
        for index, vote in enumerate(parsed)
        if vote.get("is_valid") and vote.get("direction") != "abstain"
    )
    selected_votes = [
        (
            vote,
            weights[index] if index < len(weights) else 1.0,
        )
        for index, vote in enumerate(parsed)
        if vote.get("is_valid") and vote.get("direction") == direction
    ]
    confidence_weight = sum(
        weight for vote, weight in selected_votes
        if vote.get("confidence") is not None
    )
    raw_confidence = (
        sum(float(vote["confidence"]) * weight for vote, weight in selected_votes
            if vote.get("confidence") is not None)
        / confidence_weight
        if confidence_weight
        else float(proposal.get("confidence") or 0.5)
    )
    # LLM 投 hold 时常把 confidence 写成 0.0(误以为 hold 不需要置信度),
    # 导致加权平均为 0,下游记录"hold 0%"掩盖了真实证据强度。当方向是
    # hold 且聚合 confidence 为 0 时,fallback 到 proposal.confidence,
    # 让"观望"决策也能反映阶段2 的证据强度(0.55-0.62)。
    if direction == "hold" and raw_confidence <= 0.0:
        confidence = float(proposal.get("confidence") or 0.5)
    else:
        confidence = raw_confidence
    position_weight = sum(
        weight for vote, weight in selected_votes
        if vote.get("position") is not None
    )
    target_position = (
        sum(float(vote["position"]) * weight for vote, weight in selected_votes
            if vote.get("position") is not None)
        / position_weight
        if position_weight
        else float(proposal.get("target_position") or 0.1)
    )
    if direction == "hold":
        target_position = 0.0
    sorted_scores = sorted(scores.values(), reverse=True)
    margin = (sorted_scores[0] - sorted_scores[1]) / total_weight if total_weight and len(sorted_scores) > 1 else 0.0
    direction_support = scores.get(direction, 0.0) / total_weight if total_weight else 0.0
    risk_flags = []
    for vote in parsed:
        if not vote.get("is_valid"):
            continue
        risk_flags.extend(vote.get("risk_flags") or [])
    selected_key_evidence = list(dict.fromkeys(
        str(item).strip()
        for vote, _weight in selected_votes
        for item in (vote.get("key_evidence") or [])
        if str(item).strip()
    ))[:8]
    reconsider_if = list(dict.fromkeys(
        str(vote.get("invalid_if") or "").strip()
        for vote, _weight in selected_votes
        if str(vote.get("invalid_if") or "").strip()
    ))[:8]

    return {
        "direction": direction,
        "confidence": max(0.0, min(1.0, confidence)),
        "target_position": max(0.0, min(1.0, target_position)),
        "vote_summary": scores,
        "vote_margin": round(margin, 4),
        "direction_support": round(direction_support, 4),
        "vote_count": len(parsed),
        "parsed_vote_count": parsed_vote_count,
        "invalid_vote_count": len(parsed) - parsed_vote_count,
        "vote_quorum_required": quorum_required,
        "vote_quorum_met": quorum_met,
        "participation_quorum_met": participation_quorum_met,
        "directional_vote_count": directional_vote_count,
        "directional_quorum_required": directional_quorum_required,
        "directional_quorum_met": directional_quorum_met,
        "vote_parse_modes": [
            str(vote.get("parse_mode") or "unknown") for vote in parsed
        ],
        "individual_votes": [
            {
                "role": labels[index] if index < len(labels) else f"vote_{index + 1}",
                "direction": vote.get("direction"),
                "confidence": vote.get("confidence"),
                "position": vote.get("position"),
                "effective_weight": (
                    (weights[index] if index < len(weights) else 1.0)
                    if vote.get("is_valid") else 0.0
                ),
                "is_valid": bool(vote.get("is_valid")),
                "parse_mode": str(vote.get("parse_mode") or "unknown"),
                "key_evidence": vote.get("key_evidence") or [],
                "invalid_if": vote.get("invalid_if") or "",
            }
            for index, vote in enumerate(parsed)
        ],
        "risk_flags": list(dict.fromkeys(risk_flags))[:8],
        "decision_evidence": selected_key_evidence,
        # The vote prompt defines HOLD key_evidence as the exact missing
        # decisive evidence. Preserve it so the next research round can target
        # the gap instead of replaying generic risk prose.
        "evidence_gaps": selected_key_evidence if direction == "hold" else [],
        "reconsider_if": reconsider_if,
    }


def committee_deadlock_requires_review(
    decision: Dict[str, Any],
    proposal: Dict[str, Any],
    topic: str,
) -> bool:
    """Identify an auditable deployment deadlock without approving a trade."""
    evidence = [
        item for item in (proposal.get("evidence") or [])
        if str(item).strip()
    ]
    return bool(
        "空仓资金部署" in str(topic or "")
        and str(decision.get("direction") or "").lower() == "hold"
        and bool(decision.get("vote_quorum_met"))
        and str(proposal.get("direction") or "").lower() in {"long", "short"}
        and len(evidence) >= 2
        and str(proposal.get("thesis") or "").strip()
    )


def merge_committee_deadlock_review(
    original: Dict[str, Any],
    review: Dict[str, Any],
    *,
    min_confidence: float = 0.65,
    min_direction_support: float = 0.60,
) -> Dict[str, Any]:
    """Adopt only a strong, quorate core-committee directional re-review."""
    original_copy = dict(original)
    direction = str(review.get("direction") or "hold").lower()
    qualifies = bool(
        direction in {"long", "short"}
        and review.get("vote_quorum_met")
        and float(review.get("confidence") or 0.0) >= float(min_confidence)
        and float(review.get("direction_support") or 0.0)
        >= float(min_direction_support)
        and float(review.get("target_position") or 0.0) > 0
    )
    audit = {
        "triggered": True,
        "adopted": qualifies,
        "min_confidence": float(min_confidence),
        "min_direction_support": float(min_direction_support),
        "original_direction": str(original.get("direction") or "hold"),
        "original_vote_summary": original.get("vote_summary") or {},
        "review_direction": direction,
        "review_confidence": float(review.get("confidence") or 0.0),
        "review_direction_support": float(
            review.get("direction_support") or 0.0
        ),
        "review_vote_summary": review.get("vote_summary") or {},
        "review_quorum_met": bool(review.get("vote_quorum_met")),
        "review_individual_votes": review.get("individual_votes") or [],
    }
    if not qualifies:
        original_copy["deadlock_review"] = audit
        return original_copy

    adopted = dict(review)
    adopted["deadlock_review"] = audit
    adopted["initial_committee_decision"] = {
        key: original.get(key)
        for key in (
            "direction",
            "confidence",
            "target_position",
            "vote_summary",
            "vote_margin",
            "direction_support",
            "individual_votes",
            "evidence_gaps",
            "reconsider_if",
        )
    }
    adopted["risk_flags"] = list(dict.fromkeys(
        list(original.get("risk_flags") or [])
        + list(review.get("risk_flags") or [])
    ))[:8]
    return adopted


def build_deployment_deadlock_review_prompt(
    ticker: str,
    role_view: str,
    proposal: Dict[str, Any],
    original_decision: Dict[str, Any],
    context: str,
) -> str:
    """Build a narrow second review that cannot lower the evidence bar."""
    return f"""
空仓资金部署议题中，第一轮投委会对 {ticker} 形成HOLD。请从{role_view}独立复核：
这是“事实反证成立”，还是“把一般风险/待补数据误当成否决”造成的部署死锁。

原提案（不得添加新事实）：
{json.dumps(proposal, ensure_ascii=False, default=str)[:7000]}

第一轮裁决：
{json.dumps(original_decision, ensure_ascii=False, default=str)[:5000]}

已有讨论摘要：
{context[:5000]}

只输出JSON对象：
{{
  "direction": "long/short/hold/abstain",
  "confidence": 0.0,
  "position": 0.0,
  "key_evidence": ["最关键证据1", "最关键证据2"],
  "risk_flags": ["主要风险1", "主要风险2"],
  "invalid_if": "推翻判断的具体条件"
}}

硬约束：
- 不降低证据门槛，不因为“必须部署”而买入；事实证据不足仍投HOLD。
- 不得把缺少历史日线、一般波动风险或尚未取得的数据写成已经发生的事实反证。
- 只有原提案已有至少两条可追溯证据、明确止损/期限且风险收益比可接受时，才可在仓位纪律内投long/short。
- HOLD必须指出决定性证据缺口；超出能力圈必须abstain。
- 这是模拟投资裁决，禁止真实下单。
{COMMITTEE_DECISION_BOUNDARIES}
{format_runtime_execution_policy()}
""".strip()


def committee_decision_is_predictable(decision: Dict) -> bool:
    """Return whether a committee outcome can enter the validation loop."""
    direction = str(decision.get("direction") or "hold").strip().lower()
    if direction in {"long", "short"}:
        return True
    return direction == "hold" and bool(decision.get("vote_quorum_met"))


def preflight_committee_decisions(
    decisions: List[Dict],
    current_tickers: set[str],
    normalize_ticker: Callable[[str], str],
    *,
    min_long_confidence: float | None = None,
) -> tuple[List[Dict], List[Dict[str, str]]]:
    """Separate executable committee decisions from deterministic rejections.

    This runs before quote lookup or simulated execution.  Previously non-trade
    decisions disappeared from the deployment path, leaving repeated empty-book
    rounds with only the unhelpful ``missing_approved_candidates`` label.
    """
    executable: List[Dict] = []
    rejections: List[Dict[str, str]] = []
    from sovereign_hall.services.market_data import MarketDataService
    if min_long_confidence is None:
        from sovereign_hall.core.config import get_config

        min_long_confidence = float(
            get_config().get("simulation", {}).get(
                "min_committee_confidence",
                0.65,
            )
            or 0.65
        )

    normalized_positions = {normalize_ticker(ticker) for ticker in current_tickers}

    for index, decision in enumerate(decisions):
        raw_ticker = str(decision.get("ticker") or "").strip()
        ticker = normalize_ticker(raw_ticker) if raw_ticker else ""
        direction = str(decision.get("direction") or "hold").strip().lower()
        risk_flags = [str(item) for item in (decision.get("risk_flags") or []) if str(item).strip()]
        suffix = f"；risk_flags={','.join(risk_flags[:3])}" if risk_flags else ""
        evidence_gaps = [
            str(item).strip()
            for item in (decision.get("evidence_gaps") or [])
            if str(item).strip()
        ]
        reconsider_if = [
            str(item).strip()
            for item in (decision.get("reconsider_if") or [])
            if str(item).strip()
        ]
        if evidence_gaps:
            suffix += f"；evidence_gaps={','.join(evidence_gaps[:3])}"
        if reconsider_if:
            suffix += f"；reconsider_if={','.join(reconsider_if[:3])}"
        vote_summary = decision.get("vote_summary")
        vote_count = int(decision.get("vote_count") or 0)
        parsed_vote_count = int(decision.get("parsed_vote_count") or vote_count)
        invalid_vote_count = int(decision.get("invalid_vote_count") or 0)
        directional_vote_count = int(
            decision.get("directional_vote_count") or parsed_vote_count
        )
        directional_quorum_required = int(
            decision.get("directional_quorum_required")
            or decision.get("vote_quorum_required")
            or 0
        )
        vote_margin = float(decision.get("vote_margin") or 0.0)
        vote_audit = (
            f"；vote_summary={vote_summary}；vote_margin={vote_margin:.4f}；"
            f"parsed_votes={parsed_vote_count}/{vote_count}；"
            f"directional_votes={directional_vote_count}/{directional_quorum_required}；"
            f"invalid_votes={invalid_vote_count}"
            if vote_summary is not None or vote_count
            else ""
        )
        suffix += vote_audit

        if not ticker:
            rejections.append({
                "code": "missing_ticker",
                "ticker": f"decision_{index + 1}",
                "reason": "投委会裁决缺少可识别ticker" + suffix,
            })
            continue
        if not MarketDataService.is_supported_ticker(ticker):
            rejections.append({
                "code": "invalid_ticker",
                "ticker": f"decision_{index + 1}",
                "reason": f"投委会裁决ticker不是可执行的A股/ETF六位代码: {raw_ticker!r}" + suffix,
            })
            continue
        if direction in {"hold", "neutral", "watch", "观望"}:
            quorum_met = bool(decision.get("vote_quorum_met", True))
            rejections.append({
                "code": "committee_hold" if quorum_met else "committee_incomplete",
                "ticker": ticker,
                "reason": (
                    "投委会证据未形成多头/退出裁决"
                    if quorum_met
                    else (
                        "投委会有效票不足法定人数"
                        f"(出席{parsed_vote_count}/"
                        f"{int(decision.get('vote_quorum_required') or 0)}，"
                        f"方向票{directional_vote_count}/{directional_quorum_required})"
                    )
                ) + suffix,
            })
            continue
        if direction not in {"long", "short", "sell"}:
            rejections.append({
                "code": "unsupported_direction",
                "ticker": ticker,
                "reason": f"不支持的裁决方向={direction}" + suffix,
            })
            continue
        if direction in {"short", "sell"} and ticker not in normalized_positions:
            rejections.append({
                "code": "short_without_position",
                "ticker": ticker,
                "reason": "模拟账户无该持仓且禁止裸做空",
                "decision_id": decision.get("decision_id"),
                "direction": direction,
                "target_position": float(decision.get("target_position") or 0.0),
                "confidence": float(decision.get("confidence") or 0.0),
            })
            continue
        if direction == "long" and ticker in normalized_positions:
            rejections.append({
                "code": "already_held_long",
                "ticker": ticker,
                "reason": "已有持仓；新增提案不能替代独立生命周期复核",
                "decision_id": decision.get("decision_id"),
                "direction": direction,
                "target_position": float(decision.get("target_position") or 0.0),
                "confidence": float(decision.get("confidence") or 0.0),
            })
            continue
        raw_confidence = decision.get("confidence")
        try:
            confidence = (
                float(raw_confidence) if raw_confidence is not None else None
            )
        except (TypeError, ValueError):
            confidence = None
        if (
            direction == "long"
            and confidence is not None
            and confidence < float(min_long_confidence)
        ):
            rejections.append({
                "code": "heuristic_entry_veto",
                "ticker": ticker,
                "reason": (
                    f"投委会置信度{confidence:.1%}低于统一入场硬门"
                    f"{float(min_long_confidence):.1%}；不得进入闭市队列或"
                    "在开市路径绕过同一门槛"
                ) + suffix,
                "decision_id": decision.get("decision_id"),
                "direction": direction,
                "target_position": float(decision.get("target_position") or 0.0),
                "confidence": confidence,
            })
            continue
        try:
            target_position = float(decision.get("target_position") or 0.0)
        except (TypeError, ValueError):
            target_position = 0.0
        if direction == "long" and target_position <= 0:
            rejections.append({
                "code": "zero_target_position",
                "ticker": ticker,
                "reason": "多头裁决目标仓位为0，不能进入模拟成交",
            })
            continue

        normalized = dict(decision)
        normalized["ticker"] = ticker
        normalized["direction"] = "short" if direction == "sell" else direction
        executable.append(normalized)

    return executable, rejections


# ============================================================================
# 阶段3：投委会审议（多轮辩论）
# ============================================================================
async def load_collaboration_sources(llm, db_service, round_id, proposals):
    """Hydrate dated canonical documents, excluding derived wiki summaries."""
    if db_service is None or not round_id:
        return
    conn = await db_service._get_connection()
    identities = []
    for proposal in proposals:
        ticker = str(proposal.get("ticker") or "")
        async with conn.execute(
            "SELECT DISTINCT d.id FROM documents d JOIN round_documents rd ON rd.document_id=d.id "
            "WHERE rd.round_id=? AND COALESCE(d.publish_time,'')<>'' "
            "AND d.publish_time_source IN ('page_publication_metadata','search_snippet_date',"
            "'url_path_date','structured_disclosure_notice') "
            "AND COALESCE(d.source,'')<>'obsidian_wiki' "
            "ORDER BY CASE WHEN d.title LIKE ? OR d.content LIKE ? THEN 0 ELSE 1 END, d.id LIMIT 30",
            (round_id, f"%{ticker}%", f"%{ticker}%"),
        ) as cursor:
            identities.extend(row[0] for row in await cursor.fetchall())
    sources = [await db_service.get_document(identity) for identity in dict.fromkeys(identities)]
    llm._sources[round_id] = {}
    llm._base_sources[round_id] = {}
    llm.remember_sources([row for row in sources if row], round_id)


async def supplement_model_evidence(llm, spiders, proposal, questions, *, round_id, db_service):
    """Acquire bounded, dated raw sources and persist lineage before re-review."""
    if spiders is None or db_service is None or not round_id:
        return {"status": "source_channel_unavailable", "sources": []}
    queries = await targeted_evidence_queries(llm, proposal, questions)
    return await persist_supplement_queries(llm, spiders, proposal, questions, queries,
                                            round_id=round_id, db_service=db_service)


async def targeted_evidence_queries(llm, proposal, questions):
    raw_queries = await llm.chat(
        system="针对指定标的和证据问题生成最多3个精确搜索词。只输出JSON字符串数组。",
        user=json.dumps({"ticker": proposal["ticker"], "questions": questions}, ensure_ascii=False),
        max_tokens=8000, temperature=0.2, json_array_output=True, use_cache=False,
    )
    queries = _safe_parse_json(raw_queries, None)
    if not isinstance(queries, list):
        raise ValueError(f"Invalid targeted evidence queries: {raw_queries[:200]!r}")
    if not queries or any(not isinstance(q, str) or not q.strip() for q in queries):
        raise ValueError(f"Invalid targeted evidence queries: {raw_queries[:200]!r}")
    return [f"{proposal['ticker']} {q[:150]}" for q in queries[:3]]


async def persist_supplement_queries(llm, spiders, proposal, questions, queries, *, round_id, db_service):
    from sovereign_hall.services.evidence_time import document_time_audit
    from sovereign_hall.application.run_research_round import ResearchRoundCoordinator
    from sovereign_hall.core.config import get_config

    docs = await spiders.aggressive_search(queries, max_results_per_query=3)
    urls = [str(getattr(doc, "url", "")) for doc in docs[:3]
            if str(getattr(doc, "url", "")).startswith(("http://", "https://"))]
    if urls:
        full_docs = await spiders.parallel_fetch(urls, extract_full_text=True, max_concurrent=2)
        docs = merge_documents_prefer_richer(docs, full_docs)
    docs = [doc for doc in docs if document_time_audit(doc).get("publication_time_known")][:6]
    conn = await db_service._get_connection()
    async with conn.execute("SELECT COUNT(DISTINCT document_id) FROM round_documents WHERE round_id=?",
                            (round_id,)) as cursor:
        linked_count = (await cursor.fetchone())[0]
    max_links = int(get_config().get("database", {}).get("max_round_document_links", 300))
    docs = docs[:max(0, max_links - linked_count)]
    await db_service.add_documents_batch(docs, round_id=round_id)
    lineage = await db_service.resolve_document_lineage(docs)
    source_ids = sorted({identity for identities in lineage for identity in identities})
    sources = [await db_service.get_document(identity) for identity in source_ids]
    sources = [source for source in sources if source and source.get("content")]
    await ResearchRoundCoordinator(db_service).record_event(round_id, "CollaborationEvidenceSupplemented", {
        "ticker": proposal["ticker"], "questions": questions, "queries": queries,
        "source_ids": source_ids, "review_model": llm.reviewer.model,
    })
    return {"status": "sources_persisted" if sources else "no_dated_evidence", "sources": sources}


async def stage3_ic_discussion(
    llm,
    spiders,
    proposals: list,
    topic: str,
    lessons_prompt: str = "",
    round_id: str | None = None,
    decision_callback: Callable[[Dict[str, Any]], Awaitable[None]] | None = None,
    committee_store: Any = None,
    comparison_account=None,
):
    """阶段3：投委会审议"""
    if not proposals:
        logger.warning("阶段3：无提案，跳过审议")
        return "", []

    from sovereign_hall.core import AgentRole
    from sovereign_hall.core.config import get_config
    from sovereign_hall.services.decision_tracker import DecisionRecorder

    research_config = get_config().get("research", {})
    committee_proposal_limit = int(research_config.get("committee_proposal_limit", 5) or 5)
    if getattr(llm, "collaboration_enabled", False) is True:
        committee_proposal_limit = min(committee_proposal_limit,
                                      int(llm.settings.get("max_review_proposals_per_round", 2)))
    committee_full_discussion = bool(research_config.get("committee_full_discussion", True))
    committee_min_review_depth = str(research_config.get("committee_min_review_depth", "full") or "full")
    round1_max_tokens = int(research_config.get("committee_round1_max_tokens", 12000) or 12000)
    round2_max_tokens = int(research_config.get("committee_round2_max_tokens", 10000) or 10000)
    revision_max_tokens = int(research_config.get("committee_revision_max_tokens", 8000) or 8000)
    vote_max_tokens = int(research_config.get("committee_vote_max_tokens", 5000) or 5000)
    summary_chars = int(research_config.get("committee_summary_chars", 1200) or 1200)
    vote_context_chars = int(research_config.get("committee_vote_context_chars", 6000) or 6000)
    round1_role_timeout = float(
        research_config.get("committee_round1_role_timeout_seconds", 240) or 240
    )
    round2_role_timeout = float(
        research_config.get("committee_round2_role_timeout_seconds", 180) or 180
    )
    revision_role_timeout = float(
        research_config.get("committee_revision_role_timeout_seconds", 120) or 120
    )
    vote_role_timeout = float(
        research_config.get("committee_vote_role_timeout_seconds", 90) or 90
    )
    vote_retry_timeout = float(
        research_config.get("committee_vote_retry_timeout_seconds", 60) or 60
    )
    vote_retry_max_tokens = int(
        research_config.get("committee_vote_retry_max_tokens", 1800) or 1800
    )
    deadlock_review_enabled = bool(
        research_config.get("committee_deadlock_review_enabled", True)
    )
    deadlock_review_min_confidence = float(
        research_config.get("committee_deadlock_min_confidence", 0.65) or 0.65
    )
    deadlock_review_min_support = float(
        research_config.get("committee_deadlock_min_direction_support", 0.60)
        or 0.60
    )
    deadlock_review_limit = int(
        research_config.get("committee_deadlock_max_per_round", 1) or 1
    )
    deadlock_review_timeout = float(
        research_config.get("committee_deadlock_role_timeout_seconds", 90) or 90
    )
    committee_max_concurrency = max(
        1,
        int(research_config.get("committee_max_concurrent_tasks", 3) or 3),
    )
    committee_prompt_version = str(
        research_config.get(
            "committee_prompt_version",
            "committee_roundtable_v1",
        )
        or "committee_roundtable_v1"
    )

    logger.info("========== 阶段3：投委会审议 ==========")
    print("\n" + "="*60)
    print("🔥 阶段3：投委会审议")
    print("="*60)

    AgentCls = _get_agent()

    # 创建7个智能体并设置议题上下文
    agents = {}
    for role in [AgentRole.TMT_ANALYST, AgentRole.CONSUMER_ANALYST, AgentRole.CYCLE_ANALYST,
                 AgentRole.MACRO_STRATEGIST, AgentRole.RISK_OFFICER, AgentRole.QUANT_RESEARCHER,
                 AgentRole.CIO]:
        agent = AgentCls(role, llm, spider_service=spiders)
        agent.set_topic(topic)  # 绑定到当前议题
        agents[role] = agent

    all_discussions = []
    final_decisions = []
    deadlock_reviews_used = 0

    # 每轮优先讨论最高价值提案，但默认扩大审议面并保持深度辩论。
    committee_proposals = select_committee_proposals(proposals, limit=committee_proposal_limit)
    if getattr(llm, "collaboration_enabled", False) is True:
        await load_collaboration_sources(llm, getattr(committee_store, "db_service", None),
                                         round_id, committee_proposals)
    for i, proposal in enumerate(committee_proposals):
        ticker = proposal.get('ticker', '')
        comparison_dir = getattr(llm, 'settings', {}).get('decision_comparison_capture_dir') if comparison_account is not None else None
        if comparison_dir:
            try:
                from sovereign_hall.services.decision_comparison import capture_input
                capture_input(comparison_dir, round_id, proposal, llm.original_documents(round_id), topic,
                              comparison_account, get_config().get('simulation', {}))
            except Exception:
                logger.exception('Could not capture comparison packet; continuing original committee')
        thesis = proposal.get('thesis', '')
        sector = proposal.get('sector', '')
        review_depth = choose_review_depth(proposal)
        if committee_min_review_depth == "full":
            review_depth = "full"
        elif committee_min_review_depth == "focused" and review_depth == "light":
            review_depth = "focused"
        if not committee_full_discussion and review_depth == "full":
            review_depth = "focused"
        priority_score = proposal_priority_score(proposal)
        learned_context = f"\n\n{lessons_prompt}" if lessons_prompt else ""
        analysis_format = (
            "\n\n输出要求：只讲新增判断，不复述提案；"
            "按【证据】【风险/机会】【反证/压力测试】【结论】输出；"
            "不限制必要展开，但每条都必须承担不同验证角度；"
            "必须给出正反两面推理、至少两个可证伪条件、仓位纪律、观察指标；"
            "结论必须含买入/卖出/观望、置信度和否决条件。"
            f"\n\n{format_committee_market_reference(proposal)}"
            f"\n\n{COMMITTEE_DECISION_BOUNDARIES}"
        )

        print(f"\n### 提案 {i+1}: {ticker} ({proposal.get('direction')}) | 置信度: {proposal.get('confidence', 0):.0%} | 深度: {review_depth} | score={priority_score:.2f}")
        stage_execution_audit: List[Dict[str, Any]] = []
        meeting_id = None
        if committee_store is not None:
            if not round_id:
                raise CommitteeDecisionPersistenceError(
                    "durable committee meeting requires round_id"
                )
            meeting_id = await committee_store.start_or_resume(
                round_id=round_id,
                proposal=proposal,
                review_depth=review_depth,
                prompt_version=committee_prompt_version,
            )

        async def persist_incomplete_committee_decision(
            reason: str,
        ) -> Dict[str, Any]:
            fallback_confidence = float(proposal.get("confidence") or 0.0)
            fallback_confidence = max(0.0, min(1.0, fallback_confidence))
            incomplete = {
                "decision_id": new_id("decision"),
                "meeting_id": meeting_id,
                "round_id": round_id,
                "ticker": ticker,
                "thesis": thesis,
                "direction": "hold",
                "confidence": fallback_confidence,
                "target_position": 0.0,
                "vote_summary": {
                    "long": 0.0,
                    "short": 0.0,
                    "hold": 0.0,
                    "abstain": 0.0,
                },
                "vote_margin": 0.0,
                "direction_support": 0.0,
                "vote_count": 0,
                "parsed_vote_count": 0,
                "invalid_vote_count": 0,
                "vote_quorum_required": 2,
                "vote_quorum_met": False,
                "participation_quorum_met": False,
                "directional_vote_count": 0,
                "directional_quorum_required": 2,
                "directional_quorum_met": False,
                "individual_votes": [],
                "risk_flags": ["committee_execution_incomplete"],
                "evidence_gaps": [str(reason)[:500]],
                "reconsider_if": ["重新执行投委会并取得满足法定人数的独立结构化投票"],
                "outcome_code": "committee_incomplete",
                "review_depth": review_depth,
                "priority_score": priority_score,
                "target_price": proposal.get("take_profit", 15.0),
                "stop_loss": proposal.get("stop_loss", 5.0),
                "take_profit": proposal.get("take_profit", 15.0),
                "expected_days": normalize_proposal_holding_period(proposal, topic),
                "holding_period_reason": proposal.get("holding_period_reason", ""),
                "sector": sector,
                "discussion_excerpt": "\n".join(all_discussions[-4:])[-24000:],
                "stage_execution_audit": list(stage_execution_audit),
            }
            if decision_callback is not None:
                await decision_callback(incomplete)
            if committee_store is not None and meeting_id:
                await committee_store.finish_meeting(
                    meeting_id=meeting_id,
                    status="incomplete",
                    decision_id=incomplete["decision_id"],
                    outcome_code="committee_incomplete",
                )
            return incomplete

        # ============================================================
        # 第一轮：按审议深度并发分析
        # ============================================================
        round1_tasks = [
            (agents[AgentRole.RISK_OFFICER], "风控-财务风险", f"作为风控官，分析{ticker}的财务造假风险。核心观点：{thesis}。请找出潜在风险。{learned_context}{analysis_format}", [f"{ticker} 财务", f"{ticker} 风险"]),
            (agents[AgentRole.RISK_OFFICER], "风控-最坏情况", f"作为风控官，分析{ticker}最坏情况可能跌多少。{learned_context}{analysis_format}", [f"{ticker} 历史跌幅"]),
            (agents[AgentRole.RISK_OFFICER], "风控-仓位纪律", f"作为风控官，给出{ticker}仓位上限、止损纪律、风险预算和触发减仓的量化条件。{learned_context}{analysis_format}", [f"{ticker} 风险预算", f"{ticker} 止损"]),
            (agents[AgentRole.QUANT_RESEARCHER], "量化-技术面", f"作为量化分析师，分析{ticker}的技术走势。{learned_context}{analysis_format}", [f"{ticker} K线", f"{ticker} 技术分析"]),
            (agents[AgentRole.QUANT_RESEARCHER], "量化-估值", f"作为量化分析师，分析{ticker}的估值水平PE/PB。{learned_context}{analysis_format}", [f"{ticker} 估值", f"{ticker} PE"]),
            (agents[AgentRole.QUANT_RESEARCHER], "量化-胜率赔率", f"作为量化分析师，拆解{ticker}胜率、赔率、回撤、拥挤度和交易信号有效性。{learned_context}{analysis_format}", [f"{ticker} 胜率", f"{ticker} 拥挤度"]),
            (agents[AgentRole.MACRO_STRATEGIST], "宏观-政策风险", f"作为宏观策略师，分析{ticker}面临的政策风险。{learned_context}{analysis_format}", [f"{ticker} 政策", f"{sector} 政策"]),
            (agents[AgentRole.MACRO_STRATEGIST], "宏观-时机", f"作为宏观策略师，分析当前是否是买入{ticker}的时机。{learned_context}{analysis_format}", ["A股 买入时机", "2025 投资"]),
            (agents[AgentRole.MACRO_STRATEGIST], "宏观-流动性", f"作为宏观策略师，分析流动性、利率、汇率和风险偏好对{ticker}的影响路径。{learned_context}{analysis_format}", ["A股 流动性", "利率 汇率 风险偏好"]),
            (agents[AgentRole.TMT_ANALYST], "TMT-行业", f"作为TMT分析师，从行业角度点评{ticker}。{learned_context}{analysis_format}", [f"{sector} 行业", f"{ticker} 动态"]),
            (agents[AgentRole.CONSUMER_ANALYST], "消费-行业", f"作为消费分析师，从行业角度点评{ticker}。{learned_context}{analysis_format}", [f"{sector} 消费", f"{ticker} 消费"]),
            (agents[AgentRole.CYCLE_ANALYST], "周期-行业", f"作为周期分析师，从行业周期角度点评{ticker}。{learned_context}{analysis_format}", [f"{sector} 周期"]),
            (agents[AgentRole.CIO], "CIO-综合", f"作为CIO，综合分析{ticker}的投资价值。{learned_context}{analysis_format}", [f"{ticker} 机构观点", f"{ticker} 评级"]),
            (agents[AgentRole.CIO], "CIO-组合适配", f"作为CIO，分析{ticker}在组合中的角色、与现有持仓相关性、替代标的和执行优先级。{learned_context}{analysis_format}", [f"{ticker} 组合配置", f"{ticker} 替代标的"]),
            (agents[AgentRole.TMT_ANALYST], "TMT-机会", f"作为TMT分析师，分析{ticker}的增长机会。{learned_context}{analysis_format}", [f"{ticker} 增长", f"{ticker} 前景"]),
            (agents[AgentRole.TMT_ANALYST], "TMT-竞争格局", f"作为TMT分析师，分析{ticker}的竞争格局、技术替代和产业链议价能力。{learned_context}{analysis_format}", [f"{ticker} 竞争格局", f"{sector} 产业链"]),
            (agents[AgentRole.CONSUMER_ANALYST], "消费-机会", f"作为消费分析师，分析{ticker}的增长机会。{learned_context}{analysis_format}", [f"{ticker} 业绩", f"{ticker} 增长"]),
            (agents[AgentRole.CONSUMER_ANALYST], "消费-需求验证", f"作为消费分析师，分析{ticker}需求端恢复是否真实、库存和渠道反馈是否支持提案。{learned_context}{analysis_format}", [f"{ticker} 需求", f"{ticker} 库存"]),
            (agents[AgentRole.CYCLE_ANALYST], "周期-机会", f"作为周期分析师，分析{ticker}的周期位置。{learned_context}{analysis_format}", [f"{sector} 供需"]),
            (agents[AgentRole.CYCLE_ANALYST], "周期-价格传导", f"作为周期分析师，分析{ticker}上游成本、产品价格、库存周期和利润传导。{learned_context}{analysis_format}", [f"{ticker} 价格", f"{sector} 库存"]),
            (agents[AgentRole.QUANT_RESEARCHER], "量化-资金", f"作为量化分析师，分析{ticker}的资金流向。{learned_context}{analysis_format}", [f"{ticker} 主力资金"]),
        ]
        if not committee_full_discussion and review_depth == "focused":
            focused_names = {"风控-财务风险", "风控-最坏情况", "量化-技术面", "量化-估值", "宏观-时机", "CIO-综合", "TMT-机会", "消费-机会", "周期-机会"}
            round1_tasks = [task for task in round1_tasks if task[1] in focused_names]
        elif not committee_full_discussion and review_depth == "light":
            light_names = {"风控-最坏情况", "量化-技术面", "宏观-时机", "CIO-综合"}
            round1_tasks = [task for task in round1_tasks if task[1] in light_names]
        print(f"   📝 第一轮：{len(round1_tasks)}路并发分析...")

        try:
            round1_results, round1_audit = await execute_durable_committee_stage(
                [
                    {
                        "label": name,
                        "seat_role": getattr(
                            getattr(agent, "role", None),
                            "value",
                            str(getattr(agent, "role", name)),
                        ),
                        "model": getattr(getattr(agent, "llm", None), "model", ""),
                        "provider": getattr(getattr(agent, "llm", None), "provider", ""),
                        "profile": getattr(getattr(agent, "llm", None), "profile", ""),
                        "base_url": getattr(getattr(agent, "llm", None), "base_url", ""),
                        "input_material": {
                            "task": task,
                            "proposal": proposal,
                            "discussion_context": thesis,
                            "round_id": round_id,
                        },
                        "factory": (
                            lambda agent=agent, task=task: (
                                committee_think_from_persisted_evidence(
                                    agent,
                                    task=task,
                                    proposal=proposal,
                                    discussion_context=thesis,
                                    temperature=0.8,
                                    max_tokens=round1_max_tokens,
                                    round_id=round_id,
                                )
                            )
                        ),
                    }
                    for agent, name, task, _queries in round1_tasks
                ],
                timeout_seconds=round1_role_timeout,
                stage="round1_independent_analysis",
                max_concurrency=committee_max_concurrency,
                meeting_store=committee_store,
                meeting_id=meeting_id,
                prompt_version=committee_prompt_version,
            )
            round1_audit.update({
                "input_lineage": "persisted_round_proposal",
                "round_id": round_id,
                "committee_network_search_requests": 0,
            })
            stage_execution_audit.append(round1_audit)

            task_names = [name for _, name, _, _ in round1_tasks]
            all_discussions.append(f"\n{'='*50}\n【{ticker}】第一轮分析\n{'='*50}")
            for name, result in zip(task_names, round1_results):
                all_discussions.append(f"\n[{name}]\n{result[:summary_chars]}")

            print(
                f"      ✅ 第一轮完成 "
                f"({round1_audit['completed_count']}/{round1_audit['task_count']}完成，"
                f"超时{round1_audit['timeout_count']}，错误{round1_audit['error_count']})"
            )

            round1_summary = "\n".join([f"{name}: {r[:summary_chars]}" for name, r in zip(task_names, round1_results)])

            debate_tasks = [
                (agents[AgentRole.RISK_OFFICER], "质疑", f"基于以下分析提出最尖锐的质疑，并指出哪些论证最可能错：\n{round1_summary[:vote_context_chars]}{analysis_format}", [f"{ticker} 风险", f"{ticker} 问题"]),
                (agents[AgentRole.QUANT_RESEARCHER], "数据质疑", f"基于以下分析指出数据问题、样本偏差、估值错配和交易拥挤风险：\n{round1_summary[:vote_context_chars]}{analysis_format}", [f"{ticker} 数据", f"{ticker} 估值"]),
                (agents[AgentRole.MACRO_STRATEGIST], "宏观质疑", f"基于以下分析指出宏观风险、政策反身性和市场风格切换风险：\n{round1_summary[:vote_context_chars]}{analysis_format}", ["宏观经济 风险", "市场风格 切换"]),
                (agents[AgentRole.TMT_ANALYST], "行业反驳", f"从行业角度反驳其他观点，尤其要找出被低估的产业催化和被高估的叙事：\n{round1_summary[:vote_context_chars]}{analysis_format}", [f"{sector} 趋势", f"{ticker} 催化"]),
                (agents[AgentRole.CONSUMER_ANALYST], "消费反驳", f"从消费/需求角度反驳其他观点，并检验终端需求与价格弹性：\n{round1_summary[:vote_context_chars]}{analysis_format}", [f"{sector} 消费", f"{ticker} 需求"]),
                (agents[AgentRole.CYCLE_ANALYST], "周期反驳", f"从周期角度反驳其他观点，并检验库存、价格、产能和利润传导：\n{round1_summary[:vote_context_chars]}{analysis_format}", [f"{sector} 周期", f"{sector} 价格"]),
                (agents[AgentRole.CIO], "CIO回应", f"回应各方质疑，给出组合层面的最终倾向、仓位和执行节奏：\n{round1_summary[:vote_context_chars]}{analysis_format}", [f"{ticker} 机构", f"{ticker} 评级"]),
            ]
            if not committee_full_discussion and review_depth == "focused":
                focused_debate_names = {"质疑", "数据质疑", "宏观质疑", "CIO回应"}
                debate_tasks = [task for task in debate_tasks if task[1] in focused_debate_names]
            elif not committee_full_discussion and review_depth == "light":
                debate_tasks = []

            # ============================================================
            # 第二轮：按需深度辩论
            # ============================================================
            debate_names = []
            round2_results = []
            if debate_tasks:
                print(f"   📝 第二轮：深度辩论 ({len(debate_tasks)}路)...")
                round2_results, round2_audit = await execute_durable_committee_stage(
                    [
                        {
                            "label": name,
                            "seat_role": getattr(
                                getattr(agent, "role", None),
                                "value",
                                str(getattr(agent, "role", name)),
                            ),
                            "model": getattr(getattr(agent, "llm", None), "model", ""),
                            "provider": getattr(getattr(agent, "llm", None), "provider", ""),
                        "profile": getattr(getattr(agent, "llm", None), "profile", ""),
                        "base_url": getattr(getattr(agent, "llm", None), "base_url", ""),
                            "input_material": {
                                "task": task,
                                "proposal": proposal,
                                "discussion_context": round1_summary[:vote_context_chars],
                                "round_id": round_id,
                            },
                            "factory": (
                                lambda agent=agent, task=task: (
                                    committee_think_from_persisted_evidence(
                                        agent,
                                        task=task,
                                        proposal=proposal,
                                        discussion_context=round1_summary[
                                            :vote_context_chars
                                        ],
                                        temperature=0.7,
                                        max_tokens=round2_max_tokens,
                                        round_id=round_id,
                                    )
                                )
                            ),
                        }
                        for agent, name, task, _queries in debate_tasks
                    ],
                    timeout_seconds=round2_role_timeout,
                    stage="round2_cross_challenge",
                    max_concurrency=committee_max_concurrency,
                    meeting_store=committee_store,
                    meeting_id=meeting_id,
                    prompt_version=committee_prompt_version,
                )
                round2_audit.update({
                    "input_lineage": "persisted_round_proposal",
                    "round_id": round_id,
                    "committee_network_search_requests": 0,
                })
                stage_execution_audit.append(round2_audit)

                debate_names = [name for _, name, _, _ in debate_tasks]
                all_discussions.append(f"\n{'='*50}\n【{ticker}】第二轮辩论\n{'='*50}")
                for name, result in zip(debate_names, round2_results):
                    all_discussions.append(f"\n[{name}]\n{result[:summary_chars]}")

                print(
                    f"      ✅ 第二轮完成 "
                    f"({round2_audit['completed_count']}/{round2_audit['task_count']}完成，"
                    f"超时{round2_audit['timeout_count']}，错误{round2_audit['error_count']})"
                )
            else:
                print("   📝 第二轮：轻量提案，跳过深度辩论")

            # ============================================================
            # 第三轮：二次修正与反事实复盘
            # ============================================================
            print("   🧠 第三轮：二次修正与反事实复盘...")
            revision_context = (
                f"【第一轮分析】\n{round1_summary[:vote_context_chars]}\n\n"
                f"【第二轮辩论】\n"
                + "\n".join([f"{n}: {r[:summary_chars]}" for n, r in zip(debate_names, round2_results)])
            )
            revision_tasks = [
                (agents[AgentRole.CIO], "CIO-最终修正", "整合全部争议，重写最终投资备忘录，必须说明是否推翻原提案、仓位如何调整、最重要的三条跟踪指标。"),
                (agents[AgentRole.RISK_OFFICER], "风控-否决清单", "列出可以一票否决该提案的证据、价格行为、财务信号和宏观触发条件，并给出监控频率。"),
                (agents[AgentRole.QUANT_RESEARCHER], "量化-执行计划", "给出入场、加仓、止损、止盈、回撤控制和失败样本复盘框架。"),
                (agents[AgentRole.MACRO_STRATEGIST], "宏观-情景矩阵", "构造乐观/基准/悲观三种宏观情景，分别判断该提案的胜率、赔率和仓位。"),
                (agents[AgentRole.TMT_ANALYST], "行业-催化复核", "复核行业催化、技术路线、竞争格局与供应链证据，指出最可能误判的地方。"),
                (agents[AgentRole.CONSUMER_ANALYST], "需求-验证框架", "复核需求侧证据、渠道库存、价格敏感性和消费场景变化，给出验证路径。"),
                (agents[AgentRole.CYCLE_ANALYST], "周期-拐点复核", "复核周期拐点、库存、产能、价格传导和盈利弹性，给出反转/失败条件。"),
            ]
            if not committee_full_discussion and review_depth == "focused":
                focused_revision_names = {
                    "CIO-最终修正",
                    "风控-否决清单",
                    "量化-执行计划",
                    "宏观-情景矩阵",
                }
                revision_tasks = [
                    task for task in revision_tasks
                    if task[1] in focused_revision_names
                ]
            elif not committee_full_discussion and review_depth == "light":
                revision_tasks = [
                    task for task in revision_tasks
                    if task[1] in {"CIO-最终修正", "风控-否决清单"}
                ]
            revision_results, revision_audit = await execute_durable_committee_stage(
                [
                    {
                        "label": name,
                        "seat_role": getattr(
                            getattr(agent, "role", None),
                            "value",
                            str(getattr(agent, "role", name)),
                        ),
                        "model": getattr(getattr(agent, "llm", None), "model", ""),
                        "provider": getattr(getattr(agent, "llm", None), "provider", ""),
                        "profile": getattr(getattr(agent, "llm", None), "profile", ""),
                        "base_url": getattr(getattr(agent, "llm", None), "base_url", ""),
                        "input_material": (
                            f"{task}\n\n提案：{ticker}\n核心观点：{thesis}\n\n"
                            f"讨论材料：\n{revision_context[:vote_context_chars]}"
                            f"{analysis_format}"
                        ),
                        "factory": (
                            lambda agent=agent, task=task: agent.think(
                                task=(
                                    f"{task}\n\n提案：{ticker}\n核心观点：{thesis}\n\n"
                                    f"讨论材料：\n{revision_context[:vote_context_chars]}"
                                    f"{analysis_format}"
                                ),
                                temperature=0.6,
                                max_tokens=revision_max_tokens,
                                use_memory=False,
                            )
                        ),
                    }
                    for agent, name, task in revision_tasks
                ],
                timeout_seconds=revision_role_timeout,
                stage="round3_counterfactual_revision",
                max_concurrency=committee_max_concurrency,
                meeting_store=committee_store,
                meeting_id=meeting_id,
                prompt_version=committee_prompt_version,
            )
            stage_execution_audit.append(revision_audit)
            revision_names = [name for _, name, _ in revision_tasks]
            all_discussions.append(f"\n{'='*50}\n【{ticker}】第三轮修正复盘\n{'='*50}")
            for name, result in zip(revision_names, revision_results):
                all_discussions.append(f"\n[{name}]\n{result[:summary_chars]}")
            print(
                f"      ✅ 第三轮完成 "
                f"({revision_audit['completed_count']}/{revision_audit['task_count']}完成，"
                f"超时{revision_audit['timeout_count']}，错误{revision_audit['error_count']})"
            )

            # ============================================================
            # 第四轮：投票裁决
            # ============================================================
            print("   📊 第四轮：投票...")

            full_context = build_balanced_vote_context(
                proposal,
                list(zip(task_names, round1_results)),
                list(zip(debate_names, round2_results)),
                list(zip(revision_names, revision_results)),
                vote_context_chars,
            )

            vote_tasks = [
                (agents[AgentRole.CIO], AgentRole.CIO, "CIO综合视角", 2.0),
                (agents[AgentRole.TMT_ANALYST], AgentRole.TMT_ANALYST, "TMT行业视角", 1.0),
                (agents[AgentRole.CONSUMER_ANALYST], AgentRole.CONSUMER_ANALYST, "消费行业视角", 1.0),
                (agents[AgentRole.CYCLE_ANALYST], AgentRole.CYCLE_ANALYST, "周期行业视角", 1.0),
                (agents[AgentRole.MACRO_STRATEGIST], AgentRole.MACRO_STRATEGIST, "宏观策略视角", 1.0),
                (agents[AgentRole.RISK_OFFICER], AgentRole.RISK_OFFICER, "风控视角", 1.5),
                (agents[AgentRole.QUANT_RESEARCHER], AgentRole.QUANT_RESEARCHER, "量化视角", 1.0),
            ]
            if not committee_full_discussion and review_depth == "focused":
                vote_tasks = [task for task in vote_tasks if task[2] in {"CIO综合视角", "宏观策略视角", "风控视角", "量化视角"}]
            elif not committee_full_discussion and review_depth == "light":
                vote_tasks = [task for task in vote_tasks if task[2] in {"CIO综合视角", "风控视角", "量化视角"}]

            vote_prompts = [
                build_structured_vote_prompt(ticker, role_view, full_context, learned_context)
                for _, _, role_view, _ in vote_tasks
            ]

            # 第四轮投票：逐角色超时，缺席不伪装成HOLD。
            print("      🔄 等待投票结果...")
            vote_names = [name for _, _, name, _ in vote_tasks]
            vote_results, vote_audit = await execute_durable_committee_stage(
                [
                    {
                        "label": name,
                        "seat_role": role.value,
                        "model": getattr(getattr(agent, "llm", None), "model", ""),
                        "provider": getattr(getattr(agent, "llm", None), "provider", ""),
                        "profile": getattr(getattr(agent, "llm", None), "profile", ""),
                        "base_url": getattr(getattr(agent, "llm", None), "base_url", ""),
                        "input_material": {"prompt": prompt, "output_contract": "final_json_v3_no_reasoning"},
                        "factory": (
                            lambda agent=agent, prompt=prompt: agent.think(
                                task=prompt,
                                temperature=0.4,
                                max_tokens=vote_max_tokens,
                                json_output=True,
                                use_memory=False,
                            )
                        ),
                    }
                    for (agent, role, name, _), prompt in zip(vote_tasks, vote_prompts)
                ],
                timeout_seconds=vote_role_timeout,
                stage="round4_vote",
                max_concurrency=committee_max_concurrency,
                meeting_store=committee_store,
                meeting_id=meeting_id,
                prompt_version=committee_prompt_version,
                parse_output=parse_strict_committee_vote,
            )
            retry_vote_labels = {
                str(item.get("label") or "")
                for item in (vote_audit.get("tasks") or [])
                if item.get("status") != "completed"
            }
            retry_vote_labels.update(
                name
                for name, result in zip(vote_names, vote_results)
                if not parse_strict_committee_vote(result).get("schema_valid")
            )
            retry_vote_specs = [
                {
                    "label": name,
                    "seat_role": role.value,
                    "model": getattr(getattr(agent, "llm", None), "model", ""),
                    "provider": getattr(getattr(agent, "llm", None), "provider", ""),
                        "profile": getattr(getattr(agent, "llm", None), "profile", ""),
                        "base_url": getattr(getattr(agent, "llm", None), "base_url", ""),
                    "input_material": {
                        "prompt": prompt,
                        "retry": "strict_json_repair",
                        "output_contract": "final_json_v3_no_reasoning",
                    },
                    "attempt": 1,
                    "factory": (
                        lambda agent=agent, prompt=prompt: agent.think(
                            task=(
                                f"{prompt}\n\n上一次输出缺席或未通过JSON结构校验。"
                                "若上次引用-10%账户禁开仓或-15%清仓线，它们不是当前模拟执行配置，"
                                "必须独立重审标的事实和真实风险；不能直接把HOLD改成LONG。"
                                "本次不得输出解释、Markdown或代码围栏，只输出符合上述字段约束的单个JSON对象。"
                            ),
                            temperature=0.1,
                            max_tokens=vote_retry_max_tokens,
                            json_output=True,
                            use_memory=False,
                        )
                    ),
                }
                for (agent, role, name, _weight), prompt in zip(
                    vote_tasks,
                    vote_prompts,
                )
                if name in retry_vote_labels
            ]
            if retry_vote_specs:
                retry_vote_results, retry_vote_audit = (
                    await execute_durable_committee_stage(
                        retry_vote_specs,
                        timeout_seconds=vote_retry_timeout,
                        stage="round4_vote_retry",
                        max_concurrency=committee_max_concurrency,
                        meeting_store=committee_store,
                        meeting_id=meeting_id,
                        prompt_version=committee_prompt_version,
                        parse_output=parse_strict_committee_vote,
                    )
                )
                vote_results, vote_audit = merge_committee_retry_results(
                    vote_results,
                    vote_audit,
                    [str(spec["label"]) for spec in retry_vote_specs],
                    retry_vote_results,
                    retry_vote_audit,
                    stage="round4_vote",
                )
            vote_results, vote_audit = enforce_strict_committee_vote_results(
                vote_results,
                vote_audit,
                vote_names,
                stage="round4_vote",
            )
            stage_execution_audit.append(vote_audit)
            vote_weights = [
                committee_role_weight(role, sector, topic, weight)
                for _, role, _, weight in vote_tasks
            ]
            all_discussions.append(f"\n{'='*50}\n【{ticker}】第四轮投票\n{'='*50}")
            for name, result in zip(vote_names, vote_results):
                all_discussions.append(f"\n[{name}]\n{result[:summary_chars]}")

            committee_decision = aggregate_committee_decision(
                proposal,
                vote_results,
                vote_weights=vote_weights,
                vote_labels=vote_names,
            )
            if (
                deadlock_review_enabled
                and deadlock_reviews_used < max(0, deadlock_review_limit)
                and committee_deadlock_requires_review(
                    committee_decision,
                    proposal,
                    topic,
                )
            ):
                deadlock_reviews_used += 1
                print(
                    "      🔁 触发空仓部署死锁复核：核心三角色独立判断，"
                    "不降低证据门槛"
                )
                review_specs = [
                    (
                        agents[AgentRole.CIO],
                        "CIO部署与机会成本视角",
                        2.0,
                    ),
                    (
                        agents[AgentRole.RISK_OFFICER],
                        "风控事实反证视角",
                        1.5,
                    ),
                    (
                        agents[AgentRole.QUANT_RESEARCHER],
                        "量化可执行性视角",
                        1.0,
                    ),
                ]
                review_names = [item[1] for item in review_specs]
                review_prompts = [
                    build_deployment_deadlock_review_prompt(
                        ticker,
                        role_view,
                        proposal,
                        committee_decision,
                        full_context,
                    )
                    for _agent, role_view, _weight in review_specs
                ]
                review_results, review_audit = await execute_durable_committee_stage(
                    [
                        {
                            "label": role_view,
                            "seat_role": getattr(
                                getattr(agent, "role", None),
                                "value",
                                role_view,
                            ),
                            "model": getattr(getattr(agent, "llm", None), "model", ""),
                            "provider": getattr(getattr(agent, "llm", None), "provider", ""),
                        "profile": getattr(getattr(agent, "llm", None), "profile", ""),
                        "base_url": getattr(getattr(agent, "llm", None), "base_url", ""),
                            "input_material": {"prompt": prompt, "output_contract": "final_json_v3_no_reasoning"},
                            "factory": (
                                lambda agent=agent, prompt=prompt: agent.think(
                                    task=prompt,
                                    temperature=0.2,
                                    max_tokens=vote_max_tokens,
                                    json_output=True,
                                    use_memory=False,
                                )
                            ),
                        }
                        for (agent, role_view, _weight), prompt in zip(
                            review_specs,
                            review_prompts,
                        )
                    ],
                    timeout_seconds=deadlock_review_timeout,
                    stage="deployment_deadlock_review",
                    max_concurrency=committee_max_concurrency,
                    meeting_store=committee_store,
                    meeting_id=meeting_id,
                    prompt_version=committee_prompt_version,
                    parse_output=parse_strict_committee_vote,
                )
                retry_review_labels = {
                    str(item.get("label") or "")
                    for item in (review_audit.get("tasks") or [])
                    if item.get("status") != "completed"
                }
                retry_review_labels.update(
                    name
                    for name, result in zip(review_names, review_results)
                    if not parse_strict_committee_vote(result).get("schema_valid")
                )
                retry_review_specs = [
                    {
                        "label": role_view,
                        "seat_role": getattr(
                            getattr(agent, "role", None),
                            "value",
                            role_view,
                        ),
                        "model": getattr(getattr(agent, "llm", None), "model", ""),
                        "provider": getattr(getattr(agent, "llm", None), "provider", ""),
                        "profile": getattr(getattr(agent, "llm", None), "profile", ""),
                        "base_url": getattr(getattr(agent, "llm", None), "base_url", ""),
                        "input_material": {
                            "prompt": prompt,
                            "retry": "strict_json_repair",
                            "output_contract": "final_json_v3_no_reasoning",
                        },
                        "attempt": 1,
                        "factory": (
                            lambda agent=agent, prompt=prompt: agent.think(
                                task=(
                                    f"{prompt}\n\n上一次输出缺席或未通过JSON结构校验。"
                                    "本次只输出单个JSON对象。"
                                ),
                                temperature=0.1,
                                max_tokens=vote_retry_max_tokens,
                                json_output=True,
                                use_memory=False,
                            )
                        ),
                    }
                    for (agent, role_view, _weight), prompt in zip(
                        review_specs,
                        review_prompts,
                    )
                    if role_view in retry_review_labels
                ]
                if retry_review_specs:
                    retry_review_results, retry_review_audit = (
                        await execute_durable_committee_stage(
                            retry_review_specs,
                            timeout_seconds=vote_retry_timeout,
                            stage="deployment_deadlock_review_retry",
                            max_concurrency=committee_max_concurrency,
                            meeting_store=committee_store,
                            meeting_id=meeting_id,
                            prompt_version=committee_prompt_version,
                            parse_output=parse_strict_committee_vote,
                        )
                    )
                    review_results, review_audit = merge_committee_retry_results(
                        review_results,
                        review_audit,
                        [str(spec["label"]) for spec in retry_review_specs],
                        retry_review_results,
                        retry_review_audit,
                        stage="deployment_deadlock_review",
                    )
                review_results, review_audit = enforce_strict_committee_vote_results(
                    review_results,
                    review_audit,
                    review_names,
                    stage="deployment_deadlock_review",
                )
                stage_execution_audit.append(review_audit)
                review_decision = aggregate_committee_decision(
                    proposal,
                    review_results,
                    vote_weights=[item[2] for item in review_specs],
                    vote_labels=review_names,
                )
                committee_decision = merge_committee_deadlock_review(
                    committee_decision,
                    review_decision,
                    min_confidence=deadlock_review_min_confidence,
                    min_direction_support=deadlock_review_min_support,
                )
                all_discussions.append(
                    f"\n{'='*50}\n【{ticker}】空仓部署死锁复核\n{'='*50}"
                )
                for name, result in zip(review_names, review_results):
                    all_discussions.append(f"\n[{name}]\n{result[:summary_chars]}")
                deadlock_audit = committee_decision.get("deadlock_review") or {}
                logger.info(
                    "Deployment deadlock review ticker=%s adopted=%s "
                    "direction=%s confidence=%.3f support=%.3f",
                    ticker,
                    deadlock_audit.get("adopted"),
                    deadlock_audit.get("review_direction"),
                    float(deadlock_audit.get("review_confidence") or 0.0),
                    float(deadlock_audit.get("review_direction_support") or 0.0),
                )
                if deadlock_audit.get("adopted"):
                    print(
                        f"      ✅ 死锁复核通过: {committee_decision.get('direction')} "
                        f"| confidence={float(committee_decision.get('confidence') or 0):.0%}"
                    )
                else:
                    print("      ➖ 死锁复核未通过，保留HOLD并记录具体缺口")
            if getattr(llm, "collaboration_enabled", False) is True:
                from sovereign_hall.services.model_collaboration import review_committee_decision
                from sovereign_hall.domain.portfolio.instruments import is_etf_ticker
                from sovereign_hall.services.etf_evidence_resolution import VERSION as resolution_version

                etf = is_etf_ticker(str(proposal.get('ticker') or ''))
                resolve_etf = etf and llm.settings.get('etf_evidence_mode') == resolution_version
                spool = llm.settings.get('etf_evidence_capture_dir') if etf else None

                def capture_request(packet, raw):
                    from sovereign_hall.services.research_pair_store import capture
                    try:
                        capture(spool, packet, raw, sources=llm.original_documents(round_id), settings=llm.settings)
                    except Exception:
                        logger.exception('Unable to capture ETF first review; original decision continues')

                async def supplement(questions):
                    results, audit = await execute_durable_committee_stage([{
                        "label": "DS-targeted-evidence", "seat_role": "evidence_researcher",
                        "model": llm.model, "provider": llm.provider,
                        "profile": llm.profile, "base_url": llm.base_url,
                        "input_material": {"proposal": proposal, "questions": questions},
                        "factory": lambda: supplement_and_render(questions),
                    }], timeout_seconds=float(llm.settings.get("supplement_timeout_seconds", 120)),
                        stage="ds_targeted_evidence", max_concurrency=1,
                        meeting_store=committee_store, meeting_id=meeting_id,
                         prompt_version=resolution_version if resolve_etf else "ds_research_k3_review_v1")
                    return {**json.loads(results[0]), "stage_audit": audit}

                async def supplement_and_render(questions):
                    if resolve_etf:
                        from sovereign_hall.services.etf_evidence_resolution import resolve_etf_supplement
                        now = datetime.now().astimezone()
                        async def acquire(queries):
                            if spiders is None or committee_store is None:
                                return []
                            result = await persist_supplement_queries(llm, spiders, proposal, questions, queries,
                                round_id=round_id, db_service=committee_store.db_service)
                            return result['sources']
                        response = await resolve_etf_supplement(llm, questions, proposal=proposal,
                            base_sources=llm.original_documents(round_id), evidence_cutoff=now.isoformat(),
                            decision_deadline=(now + timedelta(seconds=float(llm.settings.get('supplement_timeout_seconds', 120)))).isoformat(),
                            acquire=acquire)
                        return json.dumps(response, ensure_ascii=False, default=str)
                    response = await supplement_model_evidence(
                        llm, spiders, proposal, questions, round_id=round_id,
                        db_service=getattr(committee_store, "db_service", None),
                    )
                    return json.dumps(response, ensure_ascii=False, default=str)

                committee_decision, review_audits, review_turns = await review_committee_decision(
                    llm, proposal, committee_decision, full_context, round_id=round_id,
                    execute_stage=execute_durable_committee_stage,
                    meeting_store=committee_store, meeting_id=meeting_id,
                    supplement=supplement, learned_context=learned_context,
                    on_first_request=capture_request if spool else None, resolution_mode=resolve_etf,
                )
                stage_execution_audit.extend(review_audits)
                full_context = (
                    f"【K3.1终审 model={committee_decision['final_review_model']}】\n"
                    + json.dumps(committee_decision["final_review"], ensure_ascii=False)
                    + "\n【DS研究与原始异议】\n" + full_context
                )
                all_discussions.append("\n【K3.1终审与DS定向补证】\n" +
                                       json.dumps(review_turns, ensure_ascii=False, default=str))
                logger.info("K3.1 final review ticker=%s action=%s valid=%s direction=%s",
                            ticker, committee_decision["final_review"].get("action"),
                            committee_decision["final_review"].get("schema_valid"),
                            committee_decision["direction"])

            expected_days = normalize_proposal_holding_period(proposal, topic)
            committee_outcome_code = (
                "committee_incomplete"
                if not committee_decision.get("vote_quorum_met")
                else (
                    "committee_hold"
                    if committee_decision.get("direction") == "hold"
                    else "committee_directional"
                )
            )
            committee_decision.update({
                'decision_id': new_id("decision"),
                'meeting_id': meeting_id,
                'round_id': round_id,
                'ticker': ticker,
                'thesis': thesis,
                'cio_vote': vote_results[0][:200],
                'review_depth': review_depth,
                'priority_score': priority_score,
                'target_price': proposal.get('take_profit', 15.0),
                'stop_loss': proposal.get('stop_loss', 5.0),
                'take_profit': proposal.get('take_profit', 15.0),
                'expected_days': expected_days,
                'failure_conditions': proposal.get('reject_if', ''),
                'holding_period_reason': proposal.get('holding_period_reason', ''),
                'sector': sector,
                'discussion_excerpt': full_context[:24000],
                'stage_execution_audit': stage_execution_audit,
                'outcome_code': committee_outcome_code,
            })
            # 记录到决策追踪器
            try:
                if committee_decision_is_predictable(committee_decision):
                    recorder = DecisionRecorder()
                    prediction_id = await recorder.record_decision(
                        ticker=ticker,
                        decision=committee_decision.get('direction'),
                        confidence=committee_decision.get('confidence', 0.5),
                        target_price=float(committee_decision.get('take_profit', proposal.get('take_profit', 15.0))),
                        stop_loss=float(committee_decision.get('stop_loss', proposal.get('stop_loss', 5.0))),
                        target_unit='percentage_points',
                        discussion_context=(
                            f"{thesis[:500]}\n"
                            f"验证窗口: {expected_days}天。{proposal.get('holding_period_reason', '')[:200]}\n"
                            f"审议深度: {review_depth}; priority_score={priority_score:.2f}; "
                            f"vote_margin={committee_decision.get('vote_margin', 0):.2f}; "
                            f"vote_summary={committee_decision.get('vote_summary')}; "
                            f"individual_votes={committee_decision.get('individual_votes', [])}; "
                            f"risk_flags={committee_decision.get('risk_flags', [])}; "
                            f"decision_authority={committee_decision.get('decision_authority', 'committee_vote')}; "
                            f"final_review_model={committee_decision.get('final_review_model', '')}; "
                            f"final_review={committee_decision.get('final_review', {})}; "
                            f"evidence_gaps={committee_decision.get('evidence_gaps', [])}; "
                            f"reconsider_if={committee_decision.get('reconsider_if', [])}"
                        ),
                        expected_days=expected_days,
                        round_id=round_id,
                        decision_id=committee_decision["decision_id"],
                        defer_quote_until_execution=(
                            committee_decision.get("direction") in {"long", "short"}
                        ),
                    )
                    committee_decision["prediction_id"] = prediction_id
                    if committee_decision.get("direction") == "hold":
                        print(
                            f"      📊 观望预测已记录（±5%中性带），"
                            f"{expected_days}天后验证错失机会/避损"
                        )
                    else:
                        print(f"      📊 决策已记录，{expected_days}天后验证")
                else:
                    print("      📊 投票未达法定人数，不写入可验证预测")
            except Exception as e:
                logger.warning(f"记录决策失败: {e}")

            if decision_callback is not None:
                try:
                    await decision_callback(committee_decision)
                except Exception as exc:
                    raise CommitteeDecisionPersistenceError(
                        f"committee decision persistence failed for {ticker}: "
                        f"{type(exc).__name__}: {exc}"
                    ) from exc
            if committee_store is not None and meeting_id:
                try:
                    await committee_store.finish_meeting(
                        meeting_id=meeting_id,
                        status=(
                            "completed"
                            if committee_decision.get("vote_quorum_met")
                            else "incomplete"
                        ),
                        decision_id=committee_decision["decision_id"],
                        outcome_code=committee_outcome_code,
                    )
                except Exception as exc:
                    raise CommitteeDecisionPersistenceError(
                        f"committee meeting finalization failed for {ticker}: "
                        f"{type(exc).__name__}: {exc}"
                    ) from exc
            final_decisions.append(committee_decision)

            print(
                f"      ✅ 投票完成 "
                f"({vote_audit['completed_count']}/{vote_audit['task_count']}完成，"
                f"超时{vote_audit['timeout_count']}，错误{vote_audit['error_count']}；"
                f"有效票{committee_decision['parsed_vote_count']}/"
                f"{committee_decision['vote_count']})"
            )

        except asyncio.TimeoutError:
            print(f"      ⏰ 讨论超时，跳过")
            all_discussions.append(f"\n【{ticker}】讨论超时")
            try:
                final_decisions.append(
                    await persist_incomplete_committee_decision("投委会讨论整体超时")
                )
            except Exception as exc:
                raise CommitteeDecisionPersistenceError(
                    f"committee incomplete persistence failed for {ticker}: {exc}"
                ) from exc
        except asyncio.CancelledError:
            print(f"      ⚠️ 讨论被取消")
            all_discussions.append(f"\n【{ticker}】讨论被取消")
            if committee_store is not None and meeting_id:
                with contextlib.suppress(Exception):
                    await committee_store.finish_meeting(
                        meeting_id=meeting_id,
                        status="cancelled",
                        decision_id=None,
                        outcome_code="committee_cancelled",
                    )
            raise  # 重新抛出 CancelledError，让上层处理
        except CommitteeDecisionPersistenceError:
            if committee_store is not None and meeting_id:
                with contextlib.suppress(Exception):
                    await committee_store.finish_meeting(
                        meeting_id=meeting_id,
                        status="failed",
                        decision_id=None,
                        outcome_code="committee_persistence_failed",
                    )
            raise
        except Exception as e:
            logger.warning(
                "committee stage3 unhandled error for %s: %s: %s",
                ticker,
                type(e).__name__,
                str(e)[:400],
                exc_info=True,
            )
            print(f"      ❌ 错误({type(e).__name__}): {str(e)[:80]}")
            all_discussions.append(f"\n【{ticker}】错误({type(e).__name__}): {str(e)[:200]}")
            try:
                final_decisions.append(
                    await persist_incomplete_committee_decision(
                        f"{type(e).__name__}: {str(e)[:400]}"
                    )
                )
            except Exception as exc:
                raise CommitteeDecisionPersistenceError(
                    f"committee incomplete persistence failed for {ticker}: {exc}"
                ) from exc

    # 议题结束时清理记忆，防止跨议题污染
    for agent in agents.values():
        agent.clear_memory()

    return "\n".join(all_discussions), final_decisions


# ============================================================================
# 阶段4：综合结论 + 结构化存储
# ============================================================================
async def stage4_final_conclusion(
    llm,
    discussions: str,
    decisions: List[Dict],
    topic: str,
    memory_prompt: str = "",
) -> Dict:
    """阶段4：生成综合结论并结构化"""
    from sovereign_hall.core.config import get_config

    research_config = get_config().get("research", {})
    conclusion_context_chars = int(research_config.get("conclusion_discussion_context_chars", 24000) or 24000)

    logger.info("========== 阶段4：综合结论 ==========")
    print("\n" + "="*60)
    print("⚖️ 阶段4：综合结论")
    print("="*60)

    if not decisions:
        return {
            'topic': topic,
            'conclusion': '无有效提案',
            'key_ticker': '',
            'direction': '',
            'confidence': 0,
            'key_reasons': [],
            'action': '观望',
        }

    if not any(bool(item.get("vote_quorum_met")) for item in decisions):
        tickers = "、".join(
            str(item.get("ticker") or "")
            for item in decisions
            if str(item.get("ticker") or "")
        )
        return {
            "topic": topic,
            "conclusion": (
                f"投委会未完成：{tickers or '本轮候选'}未取得满足法定人数的"
                "独立结构化投票。本轮不是证据型观望结论，不进入预测或交易；"
                "应从持久化会议检查点重试缺席/无效席位。"
            ),
            "key_ticker": str(decisions[0].get("ticker") or ""),
            "direction": "hold",
            "confidence": 0.0,
            "key_reasons": ["committee_incomplete"],
            "action": "等待重审",
        }

    # 提取关键信息
    key_ticker = decisions[0].get('ticker', '')
    key_direction = decisions[0].get('direction', 'long')
    key_confidence = decisions[0].get('confidence', 0)
    key_thesis = decisions[0].get('thesis', '')

    try:
        response = await asyncio.wait_for(
            llm.chat(
                system="你是投资总监，负责综合各方观点给出最终裁决。",
                user=f"""
研究议题：{topic}

历史记忆与已验证结果（旧结论不是当前事实）：
{memory_prompt[:8000] if memory_prompt else "无"}

讨论内容：
{discussions[:conclusion_context_chars]}

请输出简洁的结构化结论。不要复述讨论过程，只写最终可执行判断：
## 核心判断
[买/卖/观望] [标的] | 置信度: XX%

## 关键逻辑（3条）
1. 已验证事实：
2. 核心推断：
3. 相对历史结论是维持、修正还是推翻，以及触发/否决条件：

## 操作建议
仓位: XX% | 止损: XX% | 止盈: XX%

## 风险提示
（1-2条）

若证据不足，请明确给出“观望”，仓位填0%。
""",
                temperature=0.5,
                max_tokens=5000
            ),
            timeout=300
        )

        # 解析结论
        conclusion_data = {
            'topic': topic,
            'conclusion': response,
            'key_ticker': key_ticker,
            'direction': key_direction,
            'confidence': key_confidence,
            'key_reasons': [],  # 后续可提取
            'action': '买入' if key_direction == 'long' else ('卖出' if key_direction == 'short' else '观望'),
        }

        print(f"\n✅ 结论: {key_ticker} | {key_direction} | 置信度: {key_confidence:.0%}")

        return conclusion_data

    except Exception as e:
        print(f"   ❌ 生成结论失败: {e}")
        return {
            'topic': topic,
            'conclusion': f"生成失败: {str(e)[:100]}",
            'key_ticker': key_ticker,
            'direction': key_direction,
            'confidence': key_confidence,
            'key_reasons': [],
            'action': '观望',
        }


def investment_contract_terms(decision):
    """Convert proposal percentage points to execution fractions."""
    if decision.get("direction") not in {"long", "buy"}:
        return {}
    return dict(
        holding_period_days=decision.get("expected_days"),
        strategy_stop_loss_pct=(-abs(float(decision["stop_loss"])) / 100
                               if decision.get("stop_loss") is not None else None),
        strategy_take_profit_pct=(float(decision["take_profit"]) / 100
                                 if decision.get("take_profit") is not None else None),
        failure_conditions=str(decision.get("failure_conditions") or ""),
    )


async def run_committee_approved_simulation(
    simulation,
    market_data,
    llm,
    decisions: List[Dict],
    initial_rejections: Optional[List[Dict[str, str]]] = None,
    round_id: str | None = None,
    round_coordinator=None,
    pre_reviewed_positions: Optional[List[Dict[str, Any]]] = None,
    portfolio_maintenance=None,
    proposal_reference_quotes: dict[str, dict[str, Any]] | None = None,
):
    """Run the daily simulated portfolio step after committee decisions exist."""
    from sovereign_hall.domain.portfolio.execution_policy import approved_execution_target
    from sovereign_hall.services.reward_policy import MAX_DAILY_TRADES
    trading_day = await market_data.is_trading_day()
    market_open = bool(trading_day)
    if trading_day and hasattr(market_data, "is_market_open"):
        market_open = bool(await market_data.is_market_open())
    market_session_open = bool(trading_day and market_open)

    if market_session_open:
        print(f"\n💰 根据投委会裁决执行每日投资模拟...")
    else:
        print("\n💰 当前非交易时段：继续逐仓复核、持久化投委会结果并形成待执行裁决，不模拟成交")
    history_reflection = await simulation.get_recent_reflection(limit=2)
    assets = await simulation.calculate_assets()
    performance = (
        await simulation.get_performance_metrics()
        if hasattr(simulation, "get_performance_metrics")
        else {}
    )
    logger.info(
        "SIMULATION_PIPELINE_BEGIN decisions=%s trading_day=%s market_open=%s "
        "market_session_open=%s valuation_complete=%s invested_ratio=%s "
        "net_total_return=%s health=%s",
        len(decisions),
        trading_day,
        market_open,
        market_session_open,
        assets.get("valuation_complete"),
        assets.get("invested_ratio"),
        performance.get("net_total_return"),
        performance.get("health_status"),
    )
    heuristic_context = load_latest_heuristic_context()
    if assets.get("valuation_complete"):
        print(f"   当前资产: {assets['total_assets']:.2f}元 | 现金: {assets['cash']:.2f}元 | 持仓: {assets['positions_value']:.2f}元（{assets.get('valuation_label','实时现价')}）")
    else:
        print(
            "   当前资产: N/A | 现金: "
            f"{assets['cash']:.2f}元 | 缺少实时现价: "
            f"{', '.join(assets.get('missing_price_tickers', []))}"
        )
    if heuristic_context.available:
        live_return = performance.get("net_total_return")
        live_return_text = (
            "N/A" if live_return is None else f"{float(live_return):+.2%}"
        )
        print(
            f"   模拟账户唯一绩效: 累计净收益={live_return_text} | "
            f"health={performance.get('health_status', 'valuation_incomplete')} | "
            f"当前执行安全策略={heuristic_context.policy_name} | "
            f"单标的上限{heuristic_context.max_position:.0%}"
        )
        print("   离线回测仅作诊断，不产生best/score，也不能替代模拟成交")

    print("   🔎 先执行全部现有持仓的强制生命周期复核...")
    # Research may have lasted long enough for another lifecycle boundary to
    # cross. Keep earlier fills for round accounting, never reuse old HOLDs.
    position_reviews = [
        item for item in (pre_reviewed_positions or [])
        if (item.get("execution") or {}).get("action") in {"buy", "sell"}
        and (item.get("execution") or {}).get("success") is not False
    ]
    position_reviews.extend(await (simulation.review_open_positions(round_id=round_id)
                                  if round_id else simulation.review_open_positions()))
    logger.info(
        "SIMULATION_LIFECYCLE_REVIEW positions=%s outcomes=%s",
        len(position_reviews),
        {
            action: sum(
                str(item.get("action") or "unknown") == action
                for item in position_reviews
            )
            for action in sorted({
                str(item.get("action") or "unknown")
                for item in position_reviews
            })
        },
    )
    for review in position_reviews:
        action = review.get("action", "unknown")
        ticker = review.get("ticker", "")
        reason = review.get("reason", "")
        if action == "exit":
            execution = review.get("execution") or {}
            if execution.get("action") == "sell":
                print(f"   📉 风控退出 {ticker}: {reason}")
            else:
                print(f"   ⚠️ {ticker} 触发退出但未成交: {execution.get('reason', reason)}")
        elif action.startswith("blocked_"):
            print(f"   ⛔ {ticker} 复核阻塞: {reason}")
        else:
            pnl = review.get("pnl_pct")
            pnl_text = "N/A" if pnl is None else f"{float(pnl):.1%}"
            print(f"   ➖ {ticker} 复核持有: PnL={pnl_text}；{reason}")

    # Lifecycle exits belong to the active round because their price-free
    # intents were created during its mandatory pre-research review.  Count
    # only newly committed fills; a duplicate idempotent replay is not a fill.
    lifecycle_entry_fill_count = sum(
        1
        for review in position_reviews
        if str((review.get("execution") or {}).get("action") or "") == "buy"
        and (review.get("execution") or {}).get("success") is not False
    )
    lifecycle_exit_fill_count = sum(
        1
        for review in position_reviews
        if str((review.get("execution") or {}).get("action") or "") == "sell"
        and (review.get("execution") or {}).get("success") is not False
    )
    lifecycle_fill_count = lifecycle_entry_fill_count + lifecycle_exit_fill_count

    pending_replay = (
        await simulation.replay_pending_decisions()
        if hasattr(simulation, "replay_pending_decisions")
        else {"status": "not_supported", "pending_before": 0}
    )
    if pending_replay.get("pending_before"):
        print(
            "   🗂️ 待执行裁决: "
            f"状态={pending_replay.get('status')}；"
            f"尝试={pending_replay.get('attempted', 0)}，"
            f"成交={pending_replay.get('executed', 0)}，"
            f"拒绝={pending_replay.get('rejected', 0)}，"
            f"过期={pending_replay.get('expired', 0)}，"
            f"剩余={pending_replay.get('remaining', 0)}"
        )
        for replayed in pending_replay.get("results", []):
            print(
                f"      - #{replayed.get('id')} {replayed.get('ticker', '')}: "
                f"{replayed.get('action', 'unknown')}；{replayed.get('reason', '')}"
            )
    replay_fill_count = int(pending_replay.get("executed") or 0)
    replay_entry_fill_count = int(pending_replay.get("executed_buys") or 0)
    replay_exit_fill_count = int(pending_replay.get("executed_sells") or 0)
    if lifecycle_fill_count or replay_fill_count:
        logger.info(
            "SIMULATION_CYCLE_EXISTING_INTENT_FILLS lifecycle_fills=%s "
            "lifecycle_buys=%s lifecycle_sells=%s replay_fills=%s "
            "replay_buys=%s replay_sells=%s cycle_fills_before_new_candidates=%s",
            lifecycle_fill_count,
            lifecycle_entry_fill_count,
            lifecycle_exit_fill_count,
            replay_fill_count,
            replay_entry_fill_count,
            replay_exit_fill_count,
            lifecycle_fill_count + replay_fill_count,
        )

    if round_coordinator and round_id:
        from sovereign_hall.domain.research import ResearchRoundStatus

        current_round = await round_coordinator.get(round_id)
        if (
            current_round
            and current_round.status == ResearchRoundStatus.PREDICTIONS_RECORDED
        ):
            await round_coordinator.advance(
                round_id,
                ResearchRoundStatus.PORTFOLIO_REVIEWED,
                event_type="PortfolioLifecycleReviewed",
                payload={"position_count": len(position_reviews)},
            )

    assets = await simulation.calculate_assets()
    if assets.get("valuation_complete"):
        print(
            f"   资金部署: 已投资{assets['invested_ratio']:.1%} / "
            f"目标{assets.get('target_invested_ratio', 1.0):.1%}，"
            f"待部署{assets['deployment_gap']:.2f}元"
        )
    else:
        print("   资金部署: N/A；组合账户估值不完整，禁止新增或扩大仓位")
    if assets.get('deployment_gap') is not None and assets['deployment_gap'] > 0:
        print("   规则: 现金等待须说明具体原因；缺少合格机会时可以HOLD，投入目标不能放大获批仓位")

    current_positions = assets.get('positions', {})
    current_tickers = set(current_positions.keys())
    current_ticker_codes = {simulation._normalize_ticker(ticker) for ticker in current_tickers}
    if hasattr(simulation, "record_committee_outcomes"):
        outcome_kwargs = {"source": "run_discussion"}
        if round_id is not None:
            outcome_kwargs["round_id"] = round_id
        await simulation.record_committee_outcomes(decisions, **outcome_kwargs)
    max_daily_trades = int(getattr(simulation, "max_daily_trades", MAX_DAILY_TRADES))
    prior_trade_count = (
        await simulation.count_trades_on_date()
        if hasattr(simulation, "count_trades_on_date")
        else 0
    )
    trade_count = 0
    committee_entry_fill_count = 0
    committee_exit_fill_count = 0
    print(f"   交易频率纪律: 今日已成交{prior_trade_count}/{max_daily_trades}笔；硬上限不允许绕过")
    redeployment_blockers: List[str] = []
    trade_candidates, redeployment_rejections = preflight_committee_decisions(
        decisions,
        current_tickers,
        simulation._normalize_ticker,
    )
    if initial_rejections:
        redeployment_rejections = list(initial_rejections) + redeployment_rejections
    intent_stage_recorded = False

    async def note_execution_intent(intent_id: str | None) -> None:
        nonlocal intent_stage_recorded
        if (
            not intent_id
            or intent_stage_recorded
            or not round_coordinator
            or not round_id
        ):
            return
        from sovereign_hall.domain.research import ResearchRoundStatus

        current_round = await round_coordinator.get(round_id)
        if (
            current_round
            and current_round.status == ResearchRoundStatus.PORTFOLIO_REVIEWED
        ):
            await round_coordinator.advance(
                round_id,
                ResearchRoundStatus.EXECUTION_INTENTS_CREATED,
                event_type="FirstExecutionIntentPersisted",
                payload={"intent_id": intent_id},
            )
        intent_stage_recorded = True

    async def persist_rejected_intent(
        decision: Dict[str, Any],
        *,
        ticker: str,
        direction: str,
        target_position: float,
        confidence: float,
        code: str,
        reason: str,
    ) -> None:
        if not hasattr(simulation, "create_execution_intent"):
            return
        intent_id = await simulation.create_execution_intent(
            ticker=ticker,
            direction=direction,
            target_position=target_position,
            confidence=confidence,
            reason=reason,
            round_id=round_id,
            decision_id=decision.get("decision_id"),
            priority=50 if direction in {"sell", "short"} else 100,
            idempotency_key=(
                f"{round_id or 'standalone'}:"
                f"{decision.get('decision_id') or ticker}:"
                f"{direction}"
            ),
        )
        await note_execution_intent(intent_id)
        if intent_id and hasattr(simulation, "reject_execution_intent"):
            await simulation.reject_execution_intent(
                intent_id,
                code=code,
                reason=reason,
            )

    # Actionable committee predictions that fail a price-independent preflight
    # still require a durable price-free intent and an atomic rejection
    # terminal.  HOLD and malformed/non-executable directions have no execution
    # stage and deliberately do not create an intent.
    for preflight_rejection in redeployment_rejections:
        rejected_direction = str(
            preflight_rejection.get("direction") or ""
        ).lower()
        rejected_decision_id = preflight_rejection.get("decision_id")
        if (
            rejected_direction not in {"long", "short", "sell"}
            or not rejected_decision_id
        ):
            continue
        matching_decision = next(
            (
                decision
                for decision in decisions
                if decision.get("decision_id") == rejected_decision_id
            ),
            None,
        )
        if not matching_decision:
            continue
        await persist_rejected_intent(
            matching_decision,
            ticker=str(preflight_rejection.get("ticker") or ""),
            direction=rejected_direction,
            target_position=float(
                preflight_rejection.get("target_position") or 0.0
            ),
            confidence=float(preflight_rejection.get("confidence") or 0.0),
            code=str(
                preflight_rejection.get("code") or "execution_rejected"
            ),
            reason=str(preflight_rejection.get("reason") or "执行预检否决"),
        )

    def reject(code: str, reason: str, ticker: str = "") -> None:
        item = {"code": code, "ticker": ticker, "reason": reason}
        redeployment_rejections.append(item)
        label = f"{ticker}: " if ticker else ""
        redeployment_blockers.append(f"[{code}] {label}{reason}")
        logger.warning(
            "SIMULATION_TERMINAL_REJECTION code=%s ticker=%s reason=%s",
            code,
            ticker or "-",
            str(reason or "")[:1000],
        )

    if redeployment_rejections:
        counts: Dict[str, int] = {}
        for item in redeployment_rejections:
            code = item["code"]
            counts[code] = counts.get(code, 0) + 1
            label = f"{item.get('ticker')}: " if item.get("ticker") else ""
            redeployment_blockers.append(f"[{code}] {label}{item.get('reason', '')}")
        print(
            "   🧪 投委会裁决预检否决: "
            + ", ".join(f"{code}={count}" for code, count in sorted(counts.items()))
        )
        logger.warning(
            "SIMULATION_PREFLIGHT_REJECTIONS candidates=%s counts=%s",
            len(trade_candidates),
            json.dumps(counts, ensure_ascii=False, sort_keys=True),
        )
    else:
        logger.info(
            "SIMULATION_PREFLIGHT_REJECTIONS candidates=%s counts={}",
            len(trade_candidates),
        )
    deployable_new_longs = [
        decision for decision in trade_candidates
        if decision.get("direction") == "long"
        and decision.get("ticker")
        and simulation._normalize_ticker(decision.get("ticker")) not in current_ticker_codes
    ]
    # One sizing policy for open and closed sessions. Retain the original
    # committee record; an unfilled deployment objective is not a new approval.
    trade_candidates = [
        {**decision, "approved_target_position": float(decision.get("target_position") or 0),
         "target_position": approved_execution_target(
             float(decision.get("target_position") or 0), decision.get("confidence"))
         if decision.get("direction") == "long" else 0.0}
        for decision in trade_candidates
    ]

    if round_coordinator and round_id and proposal_reference_quotes is not None and deployable_new_longs:
        from sovereign_hall.services.entry_budget_audit import approved_entry_budget_at_reference

        try:
            entries = [
                approved_entry_budget_at_reference(
                    decision, proposal_reference_quotes.get(decision["ticker"]),
                    assets, simulation.config, simulation.cost_schedule,
                )
                for decision in trade_candidates
                if decision["direction"] == "long"
            ]
            await round_coordinator.record_event(round_id, "ApprovedEntryBudgetObserved", {
                "basis": "research_reference_only",
                "entries": entries,
            })
        except Exception as error:
            logger.warning("Approved entry budget audit unavailable for %s: %s", round_id, error)

    if not market_session_open:
        pending_count = 0
        for decision in trade_candidates[:5]:
            ticker = simulation._normalize_ticker(decision.get("ticker"))
            direction = str(decision.get("direction") or "hold").lower()
            target_position = float(decision.get("target_position") or 0.0)
            confidence = float(decision.get("confidence") or 0.0)
            if direction == "long" and not assets.get("valuation_complete"):
                await persist_rejected_intent(
                    decision,
                    ticker=ticker,
                    direction=direction,
                    target_position=target_position,
                    confidence=confidence,
                    code="valuation_incomplete",
                    reason="组合账户估值不完整，禁止形成新增/扩仓待执行裁决",
                )
                reject(
                    "valuation_incomplete",
                    "组合账户估值不完整，禁止形成新增/扩仓待执行裁决",
                    ticker,
                )
                continue
            # A closed-session row is a deferred ruling, not a bypass around
            # the same price-independent heuristic gates used while the market
            # is open. Replay still fetches a fresh quote and re-runs every
            # execution gate before it can create a simulated fill.
            cap_reason = ""
            if direction == "long":
                total_assets_for_cap = float(assets.get("total_assets") or 0.0)
                position_values = assets.get("position_values") or {}
                current_position_value = float(position_values.get(ticker, 0.0) or 0.0)
                current_position_pct = (
                    current_position_value / total_assets_for_cap
                    if total_assets_for_cap > 0
                    else 0.0
                )
                current_gross_exposure = (
                    sum(float(value or 0.0) for value in position_values.values())
                    / total_assets_for_cap
                    if total_assets_for_cap > 0
                    else 0.0
                )
                signal_count = recent_prediction_observation_count(ticker)
                target_position, cap_reason = apply_heuristic_risk_cap(
                    ticker,
                    target_position,
                    confidence,
                    signal_count=signal_count,
                    current_position=current_position_pct,
                    current_gross_exposure=current_gross_exposure,
                    fresh_local_evidence=True,
                    context=heuristic_context,
                )
                if target_position <= current_position_pct:
                    await persist_rejected_intent(
                        decision,
                        ticker=ticker,
                        direction=direction,
                        target_position=target_position,
                        confidence=confidence,
                        code="heuristic_entry_veto",
                        reason=(
                            cap_reason
                            or "heuristic风控未允许形成新增或扩仓待执行裁决"
                        ),
                    )
                    reject(
                        "heuristic_entry_veto",
                        cap_reason or "heuristic风控未允许形成新增或扩仓待执行裁决",
                        ticker,
                    )
                    print(
                        f"   ⛔ {ticker}: heuristic预检否决，不形成待执行裁决；"
                        f"{cap_reason or '目标仓位未增加'}"
                    )
                    continue

            pending_reason = (
                "投委会已通过heuristic预检；非交易时段不成交，"
                "下一交易时段重新取实时行情并重过全部风控"
            )
            if cap_reason:
                pending_reason += f"；{cap_reason}"
            if hasattr(simulation, "create_execution_intent"):
                intent_id = await simulation.create_execution_intent(
                    ticker=ticker,
                    direction=direction,
                    target_position=target_position,
                    confidence=confidence,
                    reason=pending_reason,
                    round_id=round_id,
                    decision_id=decision.get("decision_id"),
                    **investment_contract_terms(decision),
                    priority=50 if direction in {"sell", "short"} else 100,
                    idempotency_key=(
                        f"{round_id or 'standalone'}:"
                        f"{decision.get('decision_id') or ticker}:"
                        f"{direction}"
                    ),
                )
                pending_result = (
                    await simulation.execute_intent(intent_id, llm=llm)
                    if intent_id
                    else {
                        "success": False,
                        "action": "error",
                        "reason": "执行裁决持久化失败",
                    }
                )
                await note_execution_intent(intent_id)
            else:
                # Compatibility seam for tests/third-party adapters. Production
                # InvestmentSimulation always uses the durable intent path.
                pending_id = await simulation.record_pending_decision(
                    ticker=ticker,
                    direction=direction,
                    target_position=target_position,
                    confidence=confidence,
                    reason=pending_reason,
                    defer_code=(
                        "non_trading_day" if not trading_day else "market_closed"
                    ),
                )
                pending_result = {
                    "success": False,
                    "action": "pending",
                    "pending_decision_id": pending_id,
                }
            pending_id = pending_result.get("pending_decision_id")
            if pending_id is not None:
                pending_count += 1
                print(f"   🗂️ {ticker}: 裁决 #{pending_id} 已排队，未记录成交价")
                logger.info(
                    "SIMULATION_PENDING_DECISION id=%s ticker=%s direction=%s "
                    "target_position=%.6f confidence=%.6f defer_code=%s",
                    pending_id,
                    ticker,
                    direction,
                    target_position,
                    confidence,
                    "non_trading_day" if not trading_day else "market_closed",
                )

        closed_reason = (
            "当前非交易日；投委会结果与逐仓复核已持久化，可执行裁决仅排队"
            if not trading_day
            else "当前不在A股交易时段；投委会结果与逐仓复核已持久化，可执行裁决仅排队"
        )
        redeployment_blockers.append(closed_reason)
        # Research can outlast the trading session. Closing the market does
        # not erase lifecycle fills committed before research, or reassign
        # deferred replay fills away from their originating rounds.
        round_fill_count = lifecycle_fill_count
        cycle_fill_count = round_fill_count + replay_fill_count
        entry_fill_count = lifecycle_entry_fill_count + replay_entry_fill_count
        exit_fill_count = lifecycle_exit_fill_count + replay_exit_fill_count
        final_assets = await simulation.calculate_assets()
        if hasattr(simulation, "record_redeployment_attempt"):
            state = await simulation.record_redeployment_attempt(
                final_assets,
                candidate_count=len(deployable_new_longs),
                trade_count=cycle_fill_count,
                entry_trade_count=entry_fill_count,
                exit_trade_count=exit_fill_count,
                pending_count=pending_count,
                blockers=redeployment_blockers,
                rejections=redeployment_rejections,
            )
            if state and final_assets.get("deployment_gap"):
                print(
                    f"   🧾 再配置队列: {state.get('status')} | "
                    f"gap={state.get('deployment_gap')} | blocker={state.get('blocker_code')}"
                )
        reflection = await (portfolio_maintenance.during(simulation.daily_reflection(llm), context="investment_reflection")
                            if portfolio_maintenance else simulation.daily_reflection(llm))
        if reflection:
            print(f"\n📝 每日投资反思:")
            print(reflection[:500] + "...")
        await simulation.save_snapshot(reflection, round_id=round_id)
        closed_terminal = select_simulation_terminal(
            round_fill_count=round_fill_count,
            pending_count=pending_count,
            trade_candidates=trade_candidates,
            decisions=decisions,
            rejections=redeployment_rejections,
        )
        logger.info(
            "SIMULATION_PIPELINE_END fills=%s replay_fills=%s cycle_fills=%s "
            "pending=%s candidates=%s valuation_complete=%s invested_ratio=%s terminal=%s",
            round_fill_count,
            replay_fill_count,
            cycle_fill_count,
            pending_count,
            len(trade_candidates),
            final_assets.get("valuation_complete"),
            final_assets.get("invested_ratio"),
            closed_terminal,
        )
        return {
            "terminal": closed_terminal,
            "fills": round_fill_count,
            "replay_fills": replay_fill_count,
            "cycle_fills": cycle_fill_count,
            "entry_fills": entry_fill_count,
            "exit_fills": exit_fill_count,
            "pending": pending_count,
            "candidate_count": len(trade_candidates),
            "rejections": redeployment_rejections,
            "assets": final_assets,
            "performance": performance,
        }

    if trade_candidates:
        bounded_candidates = trade_candidates[:5]
        for decision_index, decision in enumerate(bounded_candidates):
            ticker = simulation._normalize_ticker(decision.get('ticker'))
            if not ticker:
                continue
            if prior_trade_count + trade_count >= max_daily_trades:
                blocker = f"今日已达持久化最大交易次数 ({max_daily_trades}次)"
                reject("daily_trade_limit", blocker)
                for deferred in bounded_candidates[decision_index:]:
                    deferred_ticker = simulation._normalize_ticker(deferred.get("ticker"))
                    if not deferred_ticker:
                        continue
                    if hasattr(simulation, "create_execution_intent"):
                        deferred_intent_id = await simulation.create_execution_intent(
                            ticker=deferred_ticker,
                            direction=deferred.get("direction", "hold"),
                            target_position=float(deferred.get("target_position", 0.0)),
                            confidence=float(deferred.get("confidence", 0.5)),
                            reason="投委会裁决超过当日5笔共享硬门",
                            round_id=round_id,
                            decision_id=deferred.get("decision_id"),
                            priority=(
                                50
                                if str(deferred.get("direction") or "").lower()
                                in {"sell", "short"}
                                else 100
                            ),
                            idempotency_key=(
                                f"{round_id or 'standalone'}:"
                                f"{deferred.get('decision_id') or deferred_ticker}:"
                                f"{str(deferred.get('direction') or 'hold').lower()}"
                            ),
                            **investment_contract_terms(deferred),
                        )
                        if deferred_intent_id:
                            await note_execution_intent(deferred_intent_id)
                            await simulation.execute_intent(deferred_intent_id, llm=llm)
                    elif hasattr(simulation, "record_pending_decision"):
                        await simulation.record_pending_decision(
                            ticker=deferred_ticker,
                            direction=deferred.get("direction", "hold"),
                            target_position=float(
                                deferred.get("target_position", 0.0)
                            ),
                            confidence=float(deferred.get("confidence", 0.5)),
                            reason="投委会裁决超过当日5笔共享硬门",
                            defer_code="daily_trade_limit",
                        )
                print(f"   ⏹️ {blocker}，剩余裁决已记录到下一交易时段")
                break
            if simulation.is_in_cooldown(ticker):
                direction = str(decision.get("direction") or "hold").lower()
                confidence = float(decision.get("confidence") or 0.0)
                target_position = float(decision.get("target_position") or 0.0)
                await persist_rejected_intent(
                    decision,
                    ticker=ticker,
                    direction=direction,
                    target_position=target_position,
                    confidence=confidence,
                    code="cooldown",
                    reason="同一标的仍在交易冷却期",
                )
                reject("cooldown", "同一标的仍在交易冷却期", ticker)
                print(f"   ⏳ {ticker} 在冷却期内，跳过交易")
                continue

            direction = decision.get('direction', 'hold')
            confidence = float(decision.get('confidence', 0.5))
            target_position = float(decision.get('target_position', 0.0))
            intent_id = None
            if hasattr(simulation, "create_execution_intent"):
                # Production invariant: the committee ruling becomes a durable
                # price-free intent before any execution quote is requested.
                intent_id = await simulation.create_execution_intent(
                    ticker=ticker,
                    direction=direction,
                    target_position=target_position,
                    confidence=confidence,
                    reason="投委会裁决已持久化；等待执行时段实时行情与最终仓位计算",
                    round_id=round_id,
                    decision_id=decision.get("decision_id"),
                    priority=(
                        50
                        if str(direction).lower() in {"sell", "short"}
                        else 100
                    ),
                    idempotency_key=(
                        f"{round_id or 'standalone'}:"
                        f"{decision.get('decision_id') or ticker}:"
                        f"{str(direction).lower()}"
                    ),
                    **investment_contract_terms(decision),
                )
                await note_execution_intent(intent_id)
            current_price, price_source = await simulation.resolve_trade_price(ticker)
            if current_price is None:
                await persist_rejected_intent(
                    decision,
                    ticker=ticker,
                    direction=str(direction).lower(),
                    target_position=target_position,
                    confidence=confidence,
                    code="realtime_quote_unavailable",
                    reason="实时行情不可用",
                )
                reject("realtime_quote_unavailable", "实时行情不可用", ticker)
                print(f"   ⏭️ {ticker}: 无法获取实时现价，跳过模拟交易")
                continue

            has_position = ticker in current_ticker_codes
            if "卖出" in history_reflection and has_position and direction == "long":
                trade_position = target_position * 0.3
                trade_reason = "反思建议谨慎，小幅建仓"
            elif has_position and direction == "long":
                await persist_rejected_intent(
                    decision,
                    ticker=ticker,
                    direction=str(direction).lower(),
                    target_position=target_position,
                    confidence=confidence,
                    code="no_position_change",
                    reason="已有持仓，重复买入裁决没有形成仓位变化",
                )
                print(f"   ⏭️ {ticker} 已有持仓，跳过买入")
                continue
            else:
                trade_position = target_position
                trade_reason = f"投委会置信度{confidence:.0%}，按统一获批预算执行"
            if price_source:
                trade_reason = f"{trade_reason}；价格来源={price_source}"

            signal_count = recent_prediction_observation_count(ticker)
            # Revalue the whole account from realtime quotes before sizing.  This
            # helper is async and also returns the set of missing quotes; ignoring
            # either detail used to crash the post-exit redeployment path before a
            # committee-approved candidate could reach execute_trade().
            (
                position_values,
                total_assets_for_cap,
                missing_price_tickers,
            ) = await simulation._estimate_trade_assets(ticker, current_price)
            if missing_price_tickers and direction == "long":
                await persist_rejected_intent(
                    decision,
                    ticker=ticker,
                    direction=str(direction).lower(),
                    target_position=trade_position,
                    confidence=confidence,
                    code="valuation_incomplete",
                    reason=(
                        "组合账户估值不完整("
                        + ",".join(missing_price_tickers)
                        + ")"
                    ),
                )
                reject(
                    "valuation_incomplete",
                    f"组合账户估值不完整({','.join(missing_price_tickers)})",
                    ticker,
                )
                print(
                    f"   ⏭️ {ticker}: 组合账户估值不完整，拒绝新增/扩大模拟仓位；"
                    f"缺少实时现价: {', '.join(missing_price_tickers)}"
                )
                continue
            current_position_value = position_values.get(ticker, 0.0)
            current_gross_exposure = (
                sum(position_values.values()) / total_assets_for_cap
                if total_assets_for_cap > 0
                else 0.0
            )
            current_position_pct = (
                current_position_value / total_assets_for_cap
                if total_assets_for_cap > 0
                else 0.0
            )
            capped_position, cap_reason = apply_heuristic_risk_cap(
                ticker,
                trade_position,
                confidence,
                signal_count=signal_count,
                current_position=current_position_pct,
                current_gross_exposure=current_gross_exposure,
                fresh_local_evidence=True,
                context=heuristic_context,
            )
            if cap_reason:
                trade_reason = f"{trade_reason}；{cap_reason}"
            trade_position = capped_position
            if direction == "long" and trade_position <= current_position_pct:
                await persist_rejected_intent(
                    decision,
                    ticker=ticker,
                    direction=str(direction).lower(),
                    target_position=trade_position,
                    confidence=confidence,
                    code="heuristic_entry_veto",
                    reason=cap_reason or "heuristic风控未允许新增或扩大仓位",
                )
                reject(
                    "heuristic_entry_veto",
                    cap_reason or "heuristic风控未允许新增或扩大仓位",
                    ticker,
                )
                print(f"   ⛔ {ticker}: heuristic入场否决；{cap_reason or '目标仓位未增加'}")
                continue

            if hasattr(simulation, "create_execution_intent"):
                if intent_id and hasattr(simulation, "update_execution_intent"):
                    await simulation.update_execution_intent(
                        intent_id,
                        target_position=trade_position,
                        reason=trade_reason,
                    )
                result = (
                    await simulation.execute_intent(intent_id, llm=llm)
                    if intent_id
                    else {
                        "success": False,
                        "action": "error",
                        "reason": "执行裁决持久化失败",
                    }
                )
            else:
                result = await simulation.execute_trade(
                    ticker=ticker,
                    direction=direction,
                    target_position=trade_position,
                    current_price=current_price,
                    llm=llm,
                    reason=trade_reason,
                )

            if result.get('success') is False:
                reason = result.get('reason', '交易失败')
                result_blocker_code = str(result.get("blocker_code") or "")
                if result_blocker_code:
                    code = result_blocker_code
                elif "硬上限" in reason:
                    code = "daily_trade_limit"
                elif "交易时段" in reason or "非交易日" in reason:
                    code = "market_closed"
                elif "实时现价" in reason:
                    code = "realtime_quote_unavailable"
                elif "估值不完整" in reason:
                    code = "valuation_incomplete"
                elif "冷却期" in reason:
                    code = "cooldown"
                else:
                    code = "execution_failed"
                reject(code, reason, ticker)
                print(f"   ⏭️ {ticker}: {result.get('reason', '交易失败')}")
            elif result.get('action') == 'buy':
                print(f"   📈 买入 {ticker} {result['shares']}股 @ {result['price']:.2f} ({trade_reason})")
                trade_count += 1
                committee_entry_fill_count += 1
                logger.info(
                    "SIMULATION_FILL action=buy ticker=%s shares=%s price=%.6f "
                    "source=%s reason=%s",
                    ticker,
                    result.get("shares"),
                    float(result.get("price") or 0.0),
                    result.get("price_source") or price_source or "realtime_quote",
                    str(trade_reason)[:1000],
                )
            elif result.get('action') == 'sell':
                print(f"   📉 卖出 {ticker} {result['shares']}股 @ {result['price']:.2f} ({trade_reason})")
                trade_count += 1
                committee_exit_fill_count += 1
                logger.info(
                    "SIMULATION_FILL action=sell ticker=%s shares=%s price=%.6f "
                    "source=%s reason=%s",
                    ticker,
                    result.get("shares"),
                    float(result.get("price") or 0.0),
                    result.get("price_source") or price_source or "realtime_quote",
                    str(trade_reason)[:1000],
                )
            elif result.get('action') == 'hold' and result.get('reason'):
                reason = result.get('reason')
                code = str(result.get("blocker_code") or "")
                if not code:
                    code = "lot_size_or_cash" if any(
                        marker in reason for marker in ("一手", "资金不足", "数量不足")
                    ) else "no_position_change"
                reject(code, reason, ticker)
                print(f"   ➖ 持有 {ticker}: {result['reason']}")
    elif current_positions:
        print(f"   💤 投委会无新交易裁决，保持当前持仓不动")
        for ticker, pos in current_positions.items():
            days_held = 0
            if ticker in simulation.last_trade_records:
                try:
                    last_date = datetime.fromisoformat(simulation.last_trade_records[ticker])
                    days_held = (datetime.now() - last_date).days
                except Exception as exc:
                    logger.debug("解析持仓日期失败 %s=%r: %s", ticker, simulation.last_trade_records[ticker], exc)
            print(f"      - {ticker}: {pos['shares']}股 @ 成本{pos['avg_cost']:.2f} (持有{days_held}天)")
    else:
        if not redeployment_rejections:
            reject(
                "no_approved_intent",
                "本轮没有获批的可执行裁决，现金等待合格候选",
            )
        print(
            "   💤 当前空仓且无可执行裁决，等待合格候选；"
            "资料、投票或行情的实际阻塞另行记录"
        )
        logger.info(
            "SIMULATION_PIPELINE_IDLE code=no_approved_intent "
            "decisions=%s candidates=%s rejections=%s",
            len(decisions),
            len(trade_candidates),
            json.dumps(redeployment_rejections, ensure_ascii=False)[:4000],
        )

    final_assets = await simulation.calculate_assets()
    round_fill_count = lifecycle_fill_count + trade_count
    cycle_fill_count = round_fill_count + replay_fill_count
    entry_fill_count = (
        lifecycle_entry_fill_count
        + replay_entry_fill_count
        + committee_entry_fill_count
    )
    exit_fill_count = (
        lifecycle_exit_fill_count
        + replay_exit_fill_count
        + committee_exit_fill_count
    )
    if hasattr(simulation, "record_redeployment_attempt"):
        state = await simulation.record_redeployment_attempt(
            final_assets,
            candidate_count=len(deployable_new_longs),
            trade_count=cycle_fill_count,
            entry_trade_count=entry_fill_count,
            exit_trade_count=exit_fill_count,
            blockers=redeployment_blockers,
            rejections=redeployment_rejections,
        )
        if state and final_assets.get("deployment_gap"):
            print(
                f"   🧾 再配置队列: {state.get('status')} | "
                f"gap={state.get('deployment_gap')} | blocker={state.get('blocker_code')}"
            )
    if final_assets.get("valuation_complete"):
        print(f"   📊 交易后: 现金 {final_assets['cash']:.2f}元 | 持仓 {final_assets['positions_value']:.2f}元（{final_assets.get('valuation_label','实时现价')}）")
    else:
        print(
            f"   📊 交易后: 现金 {final_assets['cash']:.2f}元 | 当前资产N/A；"
            f"缺少实时现价: {', '.join(final_assets.get('missing_price_tickers', []))}"
        )
    final_performance = (
        await simulation.get_performance_metrics()
        if hasattr(simulation, "get_performance_metrics")
        else {}
    )
    final_return = final_performance.get("net_total_return")
    final_return_text = (
        "N/A" if final_return is None else f"{float(final_return):+.2%}"
    )
    print(
        "   唯一绩效结算: "
        f"模拟账户累计净收益={final_return_text} | "
        f"本轮新增成交={cycle_fill_count} "
        f"(当前round={round_fill_count}, pending replay={replay_fill_count}) | "
        f"health={final_performance.get('health_status', 'valuation_incomplete')}"
    )
    if cycle_fill_count == 0:
        print("   本轮绩效改进=N/A（没有新增模拟成交，不允许声明策略收益改进）")
    else:
        print(
            "   本轮有可审计新增成交；改进值必须由本次实时score"
            "相对前次实时计量计算，不由成交数、代码或离线结果证明"
        )
    logger.info(
        "SIMULATION_PIPELINE_END fills=%s replay_fills=%s cycle_fills=%s "
        "entry_fills=%s exit_fills=%s "
        "candidates=%s rejections=%s "
        "valuation_complete=%s invested_ratio=%s net_total_return=%s health=%s",
        round_fill_count,
        replay_fill_count,
        cycle_fill_count,
        entry_fill_count,
        exit_fill_count,
        len(trade_candidates),
        len(redeployment_rejections),
        final_assets.get("valuation_complete"),
        final_assets.get("invested_ratio"),
        final_performance.get("net_total_return"),
        final_performance.get("health_status"),
    )

    reflection = await (portfolio_maintenance.during(simulation.daily_reflection(llm), context="investment_reflection")
                        if portfolio_maintenance else simulation.daily_reflection(llm))
    if reflection:
        print(f"\n📝 每日投资反思:")
        print(reflection[:500] + "...")
    await simulation.save_snapshot(reflection, round_id=round_id)
    terminal = select_simulation_terminal(
        round_fill_count=round_fill_count,
        pending_count=0,
        trade_candidates=trade_candidates,
        decisions=decisions,
        rejections=redeployment_rejections,
    )
    return {
        "terminal": terminal,
        # ``fills`` remains the active round's fill count so a replay keeps
        # its originating round_id. ``cycle_fills`` is the operational count
        # for this invocation and includes fills from deferred-intent replay.
        "fills": round_fill_count,
        "replay_fills": replay_fill_count,
        "cycle_fills": cycle_fill_count,
        "entry_fills": entry_fill_count,
        "exit_fills": exit_fill_count,
        "pending": 0,
        "candidate_count": len(trade_candidates),
        "rejections": redeployment_rejections,
        "assets": final_assets,
        "performance": final_performance,
    }


def select_simulation_terminal(
    *,
    round_fill_count: int,
    pending_count: int,
    trade_candidates: List[Dict[str, Any]],
    decisions: List[Dict[str, Any]],
    rejections: List[Dict[str, Any]],
) -> str:
    """Choose one canonical terminal from durable pipeline facts.

    Candidate evidence that reached a repeated-candidate, lot-feasibility or
    execution hard gate must remain distinguishable from a stage-2 response
    that contained no usable evidence at all.
    """
    if round_fill_count > 0:
        return "filled"
    if pending_count > 0:
        return "market_closed_pending"
    candidate_screen_rejection_codes = {
        "proposal_lot_infeasible",
        "repeated_candidate_cooldown",
    }
    has_candidate_screen_rejection = any(
        str(item.get("code") or "") in candidate_screen_rejection_codes
        for item in rejections
    )
    if trade_candidates or has_candidate_screen_rejection:
        return "execution_rejected"
    if any(
        str(item.get("direction") or "hold").lower()
        in {"long", "buy", "short", "sell"}
        for item in decisions
    ):
        return "execution_rejected"
    if decisions:
        if any(not bool(item.get("vote_quorum_met")) for item in decisions):
            return "failed"
        return "committee_hold"
    return "no_evidence"


def round_has_operational_result(
    final_round: Any,
    simulation_result: Optional[Dict[str, Any]] = None,
) -> bool:
    """Return whether a completed loop made durable production progress.

    A deferred intent replay keeps the fill on its originating ``round_id``.
    Consequently the current research round may correctly remain
    ``no_evidence`` while this invocation still committed a real simulated
    fill.  Such activity must reset the empty-round backoff without relabeling
    the current round or treating research coverage as reward.
    """
    if final_round is None:
        return False
    status = getattr(final_round, "status", None)
    status_value = getattr(status, "value", status)
    if str(status_value or "") != "completed":
        return False
    cycle_fills = int((simulation_result or {}).get("cycle_fills") or 0)
    # execution_rejected / committee_hold end with no executable proposal and must not reset backoff.
    return bool(
        cycle_fills > 0
        or getattr(final_round, "terminal_code", None)
        in {"filled", "market_closed_pending"}
    )


# ============================================================================
# 主循环
# ============================================================================
async def maintain_storage_once():
    """Run the exact between-round path for local recovery and diagnosis."""
    from sovereign_hall.services.database import DatabaseService
    from sovereign_hall.services.storage_governor import StorageGovernor
    from sovereign_hall.services.wiki_knowledge import WikiStore
    db = DatabaseService(str(project_root / "data" / "sovereign_hall.db"))
    try:
        governor = StorageGovernor(db, WikiStore(project_root / "data" / "knowledge"))
        await governor.initialize()
        snapshot = await governor.before_round()
        result = {"maintenance": governor.last_maintenance, "snapshot": snapshot.to_dict()}
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return result
    finally:
        await db.close()


async def await_storage_capacity(governor, pause_seconds=60, *, portfolio_maintenance=None):
    """Keep the service alive while online maintenance pauses new writes."""
    from sovereign_hall.services.storage_governor import storage_capacity_state, storage_pressure_message
    last_notice = None
    paused = False
    while True:
        snapshot = await (portfolio_maintenance.during(governor.before_round(), context='storage_capacity_wait')
                          if portfolio_maintenance is not None else governor.before_round())
        if snapshot.research_round_allowed:
            if paused:
                logger.info('STORAGE_RECOVERED 存储限制已解除，自动恢复研究: %s', snapshot.to_dict())
                print('\n✅ 存储限制已解除，自动恢复研究')
            return snapshot
        paused = True
        maintenance = dict(governor.last_maintenance or {})
        archive = getattr(governor, 'last_archive', None) or maintenance.get('archive', {}) or {}
        maintenance['archive'] = archive
        notice_key = (storage_capacity_state(snapshot, maintenance),
                      snapshot.database.bulk_writes_allowed, snapshot.knowledge.bulk_writes_allowed,
                      maintenance.get('error'), archive.get('error'))
        # Status snapshots and maintenance reports keep updating. Repeat the
        # user-facing warning only when the waiting reason changes.
        if notice_key != last_notice:
            notice = storage_pressure_message(snapshot, maintenance)
            logger.warning('STORAGE_PRESSURE %s；进程持续运行，达到写入条件后自动恢复', notice)
            print('\n' + notice + '；进程持续运行，达到写入条件后自动恢复')
            last_notice = notice_key
        delay = float(pause_seconds)
        if archive.get('retry_after_seconds') is not None:
            delay = min(delay, max(.01, float(archive['retry_after_seconds'])))
        if snapshot.recovery_targets and (archive.get('can_continue') or archive.get('progressed')):
            delay = min(delay, 5)
        await sleep_with_metabolism(governor, max(.01, delay), context="storage_capacity_wait",
                                    portfolio_maintenance=portfolio_maintenance)


async def sleep_with_metabolism(governor, seconds, *, context, portfolio_maintenance=None):
    """Spend idle time digesting storage first, then sleep whatever remains."""
    metabolize = getattr(governor, 'metabolize', None)
    if metabolize is not None and seconds >= 5:
        started = time.monotonic()
        work = metabolize(budget_seconds=min(120.0, seconds * .8), context=context)
        try:
            report = await (portfolio_maintenance.during(work, context=f"sleep_metabolism:{context}")
                            if portfolio_maintenance is not None else work)
            if report.get('steps'):
                logger.info('SLEEP_METABOLISM context=%s %s', context, report)
        except Exception as exc:
            logger.warning('SLEEP_METABOLISM context=%s failed: %s', context, exc)
        seconds = max(0.0, seconds - (time.monotonic() - started))
    if portfolio_maintenance is None:
        await asyncio.sleep(seconds)
    else:
        await portfolio_maintenance.sleep(seconds, context=context)


async def start_research_round_when_ready(coordinator, portfolio_maintenance, *, pause_seconds=5, **fields):
    """Retry only atomic round admission, keeping account duty alive while waiting."""
    while True:
        try:
            return await coordinator.start(**fields)
        except sqlite3.OperationalError as exc:
            code = getattr(exc, 'sqlite_errorcode', 0) & 255
            if code not in {sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED, sqlite3.SQLITE_FULL}:
                raise
            logger.warning("RESEARCH_DATABASE_WAIT code=%s reason=%s; retrying without starting a new round",
                           getattr(exc, 'sqlite_errorname', code), exc)
            await portfolio_maintenance.sleep(pause_seconds, context="database_write_wait")


async def main():
    # Register each resource before initialization, so a startup failure cannot
    # leak a connection/HTTP client into an automatic database recovery attempt.
    async with contextlib.AsyncExitStack() as resources:
        await _main(resources)


async def _main(resources):
    from sovereign_hall.core.config import get_config
    from sovereign_hall.services.database import DatabaseService
    from sovereign_hall.services.decision_tracker import DecisionRecorder
    from sovereign_hall.services.learning_engine import LearningEngine
    from sovereign_hall.services.model_collaboration import create_llm_client
    from sovereign_hall.services.market_data import get_market_data
    from sovereign_hall.services.spider_service import SearchQueryGenerator, SpiderSwarm
    from sovereign_hall.services.storage_governor import StorageGovernor
    from sovereign_hall.application.run_research_round import ResearchRoundCoordinator
    from sovereign_hall.domain.research import ResearchRoundStatus

    args = parse_args()
    if args.storage_maintenance_only:
        await maintain_storage_once()
        return

    print("\n" + "="*60)
    print("🔥 Sovereign Hall - 无限 Token 焚化炉")
    print("="*60)
    print("设计目标：")
    print("  - 预设议题池，循环研究")
    print("  - 本地知识库 + 多轮辩论" if args.local_only else "  - 高并发搜索 + 多轮辩论")
    print("  - 结构化存储结论")
    print("  - 0.1秒间隔，持续燃烧Token")
    print("="*60 + "\n")

    # ========== 加载历史统计 ==========
    from sovereign_hall.services.persistence import get_persistence
    persistence = get_persistence()
    prev_stats = persistence.load_previous_stats()
    if prev_stats and prev_stats.get('total_tokens', 0) > 0:
        print(f"📊 历史累计统计:")
        print(f"   - 累计Token: {format_token_breakdown(prev_stats)}")
        print(f"   - 累计成本: {format_cost_breakdown(prev_stats)}")
        print(f"   - 请求次数: {prev_stats.get('total_requests', 0):,}")
        print(f"   - 已讨论话题: {len(prev_stats.get('topics_discussed', []))}个")
        print(f"   - 已完成轮次: {prev_stats.get('total_rounds', 0)}轮")
        print()

    # ========== 启动自检 ==========
    print("🔍 系统自检...")

    # 1. 清理旧日志（保留最近10份）
    log_dir = project_root / "data" / "logs"
    if log_dir.exists():
        log_files = sorted(log_dir.glob("sovereign_hall_*.log*"), key=lambda x: x.stat().st_mtime, reverse=True)
        for i, f in enumerate(log_files):
            if i >= 10:  # 保留最近10份
                try:
                    f.unlink()
                    print(f"   🗑️  删除旧日志: {f.name}")
                except Exception as exc:
                    logger.debug("删除旧日志失败 %s: %s", f, exc)

    # 2. 重置 Spider 告警状态（避免启动时无法搜索）
    from sovereign_hall.services.spider_service import SpiderSwarm
    SpiderSwarm._consecutive_failures = 0
    SpiderSwarm._alarm_mode = False
    print("   ✅ Spider 告警状态已重置")

    # 3. 初始化 Vector DB
    from sovereign_hall.services.vector_db import VectorDatabase
    config = get_config()
    vector_config = config.get('vector_db', {})
    vector_dim = vector_config.get('dimension', 1024)
    vector_db = VectorDatabase(
        dimension=vector_dim,
        max_documents=vector_config.get("max_documents"),
    )
    resources.push_async_callback(vector_db.close)

    db_path = project_root / "data" / "sovereign_hall.db"

    config = get_config()
    llm_config = config.get_llm_config()
    system_config = config.get("system", {})
    research_config = config.get("research", {})
    daily_budget = DailyTokenBudget(
        TOKEN_BUDGET_FILE,
        budget=system_config.get("daily_token_budget"),
    )
    daily_budget_pause = int(system_config.get("daily_budget_pause_seconds", 3600) or 3600)
    validation_batch_size = int(system_config.get("validation_batch_size", 100) or 100)
    storage_pressure_pause = max(
        10,
        int(system_config.get("storage_pressure_pause_seconds", 60) or 60),
    )
    topic_cooldown_hours = int(system_config.get("topic_cooldown_hours", DEFAULT_TOPIC_COOLDOWN_HOURS) or 0)
    search_query_count = int(research_config.get("search_query_count", 30) or 30)
    wiki_ingest_max_docs = int(
        research_config.get(
            "wiki_ingest_max_docs_per_round",
            research_config.get("stage2_max_docs", 30),
        )
        or 0
    )
    force_search_interval = int(research_config.get("force_search_interval", 1) or 0)
    if args.local_only:
        force_search_interval = 0

    llm = create_llm_client(
        max_concurrent=int(llm_config.get('max_concurrent', 12)),
    )
    resources.push_async_callback(llm.close)
    # 从配置中读取 Spider 并发数（已降低防止被封）
    spider_config = config.get_spider_config()
    spiders = SpiderSwarm(
        max_concurrent=spider_config.get('max_concurrent', 10),
        network_enabled=not args.local_only,
    )
    resources.push_async_callback(spiders.close)

    if not args.skip_preflight:
        preflight_ok = await run_startup_preflight(
            llm,
            spiders,
            check_search=not args.local_only,
        )
        if not preflight_ok:
            await spiders.close()
            await llm.close()
            raise RuntimeError("启动前联通性检查未通过")
    else:
        print("⚠️ 已跳过启动前 LLM/Embedding/搜索联通性检查")
    if args.local_only:
        print("🛡️ local-only 已生效：资料网络搜索被 SpiderSwarm 共享硬门禁止")

    db_service = DatabaseService(str(db_path))
    resources.push_async_callback(db_service.close)
    await db_service._init_db()
    await db_service.init_report_tables()
    from sovereign_hall.services.research_history_repair import repair_history
    history_repair = await asyncio.to_thread(repair_history, db_path, apply=True)
    logger.info('Research history integrity check: %s', history_repair)
    round_coordinator = ResearchRoundCoordinator(db_service)
    recovered_rounds = await round_coordinator.recover_abandoned_rounds()
    # PR1.3 — register an immutable policy snapshot once at production start.
    # The snapshot captures the actually loaded decision code, effective
    # config, prompt versions and model settings.  Each natural round links
    # to this snapshot via policy_snapshot_id so a future replay can recover
    # the exact policy version that produced a decision.
    from sovereign_hall.services.policy_snapshot_service import (
        PolicyManifest,
        PolicySnapshotService,
        runtime_code_artifacts,
    )

    policy_snapshot_service = PolicySnapshotService(str(db_path))
    policy_snapshot_manifest = PolicyManifest(
        policy_family="run_discussion",
        version="run_discussion_runtime_manifest_v2",
        code_artifacts=runtime_code_artifacts(Path(__file__).resolve().parent, "run_discussion.py"),
        effective_config=(
            config.to_dict() if hasattr(config, "to_dict") else {}
        ),
        prompt_versions={
            "committee": {
                "version": str(config.get("investment", {}).get("committee_prompt_version", "committee_roundtable_v1")),
            },
            "run_discussion": {
                "version": "run_discussion_canonical_v1",
            },
        },
        model_versions={
            "committee": {
                "model": str(llm.model or "unknown"),
                "provider": str(llm.provider or "unknown"),
                "temperature": float(llm_config.get("temperature", 0.0) or 0.0),
            },
            "final_review": {
                "model": str(getattr(getattr(llm, "reviewer", None), "model", "")),
                "profile": str(getattr(getattr(llm, "reviewer", None), "profile", "")),
            },
        },
        policy_module_versions={
            "portfolio_policy": "v1",
            "execution_policy": "v1",
            "heuristic_policy": "v1",
        },
        source_manifest_path=__file__,
        change_reason="identify the current canonical runtime by immutable source/config/model/prompt content",
        changes_behavior=True,
    ).with_content_version()
    try:
        policy_snapshot = await policy_snapshot_service.register(
            policy_snapshot_manifest
        )
        policy_snapshot_id = policy_snapshot.snapshot_id
        logger.info(
            "Registered policy snapshot %s (content_hash=%s)",
            policy_snapshot_id,
            policy_snapshot.content_hash,
        )
    except Exception as snapshot_error:
        # A failed snapshot registration must not block production.  Round
        # creation will record a NULL policy_snapshot_id and an audit event
        # so the gap is visible.
        policy_snapshot_id = None
        logger.warning(
            "Policy snapshot registration failed; rounds will record NULL: %s",
            snapshot_error,
        )
    if recovered_rounds:
        logger.warning(
            "Recovered %s abandoned research round(s) before production resumed: %s",
            len(recovered_rounds),
            [item["round_id"] for item in recovered_rounds],
        )
        print(
            "   ♻️ 已原子收敛 "
            f"{len(recovered_rounds)} 个上一进程遗留的无终态研究轮"
        )
    vector_db.set_database_service(db_service)
    storage_governor = StorageGovernor(db_service, vector_db.knowledge.store)
    resources.push_async_callback(storage_governor.close)
    # Sleep-time distillation shares the research token counter and daily cap.
    research_llm = getattr(llm, "research", llm)
    storage_governor.configure_distiller(
        token_stats=getattr(research_llm, "token_stats", None),
        budget_ok=lambda: not daily_budget.exceeded(llm.get_stats().get("total_tokens", 0)),
    )
    market_data = get_market_data()
    resources.push_async_callback(market_data.close)

    # 初始化投资模拟
    from sovereign_hall.services.investment_simulation import InvestmentSimulation
    from sovereign_hall.services.committee_meeting_store import CommitteeMeetingStore
    # Research batches and fills must never share a SQLite transaction. This
    # separate connection has one portfolio owner; no second account process.
    account_db_service = DatabaseService(str(db_path))
    resources.push_async_callback(account_db_service.close)
    await account_db_service._init_db()
    simulation = InvestmentSimulation(account_db_service)
    await simulation.initialize()
    await simulation.init_tables()
    from sovereign_hall.application.execute_simulation_cycle import validate_balance_checkpoint
    async with account_db_service.transaction(immediate=True) as conn:
        reconciliation = await validate_balance_checkpoint(conn, simulation.cash,
            {ticker: int(position["shares"]) for ticker, position in simulation.positions.items()})
    logger.info("SIMULATION_BALANCE_CHECKPOINT %s", json.dumps(reconciliation, ensure_ascii=False))
    from sovereign_hall.services.portfolio_maintenance import PortfolioMaintenance
    portfolio_maintenance = PortfolioMaintenance(
        simulation,
        status_path=project_root / "data" / "portfolio_maintenance_status.json",
        policy_snapshot_id=policy_snapshot_id,
    )
    from sovereign_hall.services.forward_runtime import FrozenForwardEvaluation
    continuous_evaluation = FrozenForwardEvaluation(account_db_service, market_data,
        root=project_root / "runs" / "forward_evaluation",
        policy=dict(config.get("simulation", {})))
    resources.push_async_callback(continuous_evaluation.close)
    try:
        await continuous_evaluation.initialize()
        portfolio_maintenance.evaluation = continuous_evaluation
    except Exception as evaluation_error:
        logger.exception("Forward evaluation initialization failed; account maintenance continues")
        await continuous_evaluation.close()
        continuous_evaluation = None
        async with db_service.transaction() as conn:
            await conn.execute("INSERT OR REPLACE INTO system_stats(key,value,updated_at) VALUES "
                "('continuous_evaluation_status',?,?)",
                (json.dumps({"evaluation_status": "data_blocked", "reason": str(evaluation_error)}), datetime.now().isoformat()))
    committee_store = CommitteeMeetingStore(db_service)
    print(f"   ✅ 投资模拟已初始化 (初始资金: {simulation.initial_capital}元)")

    # Loading a large vault can span multiple position reviews. The sole
    # portfolio owner services the book until the research view is ready.
    await portfolio_maintenance.during(vector_db.initialize(), context="startup_knowledge")
    print(f"   ✅ Vector DB 已初始化 (当前: {len(vector_db.documents)} 条)")
    initial_storage = await storage_governor.initialize()
    logger.info("Storage governor initialized: %s", initial_storage.to_dict())
    print("✅ 自检完成\n")

    query_gen = SearchQueryGenerator(llm)

    # 加载已完成议题
    completed_topics = load_completed_topics()

    # 从持久化加载历史轮次
    prev_stats = persistence.load_previous_stats()
    iteration = prev_stats.get('total_rounds', 0) if prev_stats else 0
    start_time = datetime.now()

    active_round_id: Optional[str] = None
    try:
        storage_governor.start_background()
        # 连续无结果计数
        empty_rounds = 0
        docs = []
        proposals = []

        # 初始化验证（处理之前的待验证决策）
        try:
            recorder = DecisionRecorder(str(db_path))
            lineage_recovery = await recorder.recover_deferred_prediction_lineage()
            if lineage_recovery.get("recovered", 0):
                logger.warning(
                    "Recovered %s exact pending prediction lineage row(s): %s",
                    lineage_recovery["recovered"],
                    lineage_recovery["prediction_ids"],
                )
            terminal_reconciliation = (
                await recorder.reconcile_deferred_prediction_terminals()
            )
            if terminal_reconciliation.get("reconciled", 0):
                logger.warning(
                    "Reconciled %s exact terminal deferred prediction row(s): %s",
                    terminal_reconciliation["reconciled"],
                    terminal_reconciliation["prediction_ids"],
                )
            validation_result = await portfolio_maintenance.during(
                recorder.validate_pending(max_count=20), context="startup_validation")
            if validation_result.get('validated', 0) > 0:
                logger.info(f"启动时验证了 {validation_result['validated']} 条历史决策")
        except Exception as e:
            logger.debug(f"初始验证失败: {e}")

        while True:
            if args.max_rounds and (iteration - (prev_stats.get('total_rounds', 0) if prev_stats else 0)) >= args.max_rounds:
                print(f"\n✅ 已达到 --max-rounds={args.max_rounds}，退出")
                break

            # The same portfolio owner services existing rulings before any
            # research admission or long research-only sleep. No second writer.
            await portfolio_maintenance.run_if_due(context="between_rounds")
            current_tokens = llm.get_stats().get("total_tokens", 0)
            if daily_budget.exceeded(current_tokens):
                used = daily_budget.used_today(current_tokens)
                logger.warning(
                    f"今日Token预算已用尽: {format_token(used)}/{format_token(daily_budget.budget)}，暂停{daily_budget_pause}秒"
                )
                await portfolio_maintenance.sleep(daily_budget_pause, context="daily_token_budget_wait")
                continue

            await await_storage_capacity(
                storage_governor, storage_pressure_pause,
                portfolio_maintenance=portfolio_maintenance,
            )

            # 连续无结果时：末尾已经按 empty_rounds 做了指数退避或长休眠。
            # 这里只保留一个低阈值的短延迟，避免在议题切换瞬间重复打 LLM。
            if 3 <= empty_rounds < 10:
                wait_seconds = min(30, 5 * (empty_rounds - 2))
                logger.info(
                    "连续%s轮无可执行提案，下一轮开始前等待%s秒",
                    empty_rounds,
                    wait_seconds,
                )
                await portfolio_maintenance.sleep(wait_seconds, context="empty_round_wait")

            # 选择议题
            recent_topics = load_recent_topics(db_path, topic_cooldown_hours)
            base_topic = select_next_topic(completed_topics, recent_topics=recent_topics)
            if base_topic is None:
                wait_seconds = min(3600, max(300, topic_cooldown_hours * 60))
                print(f"\n💤 所有议题都在 {topic_cooldown_hours} 小时冷却期内，休息 {wait_seconds} 秒")
                await portfolio_maintenance.sleep(wait_seconds, context="topic_cooldown_wait")
                continue
            research_assets = None
            account_as_of = datetime.now().astimezone().isoformat()
            try:
                research_assets = await simulation.calculate_assets()
                redeployment_state = await simulation.get_redeployment_state()
                topic = prioritize_deployment_research(
                    base_topic,
                    research_assets,
                    redeployment_state,
                )
            except Exception as exc:
                logger.warning("读取资金部署状态失败，保持原研究议题: %s", exc)
                topic = base_topic

            iteration += 1
            docs = []
            proposals = []
            # Reset every iteration so an exception cannot reuse the previous
            # round's fill activity when deciding empty-round backoff.
            simulation_result: Dict[str, Any] = {}
            round_search_audit: Dict[str, Any] = {}
            round_search_availability = "not_attempted"
            research_source_failure = False
            round_start = datetime.now()
            round_start_stats = llm.get_stats()
            round_record = await start_research_round_when_ready(
                round_coordinator, portfolio_maintenance,
                base_topic=base_topic,
                research_objective=topic,
                prompt_version="run_discussion_canonical_v1",
                policy_snapshot_id=policy_snapshot_id,
            )
            active_round_id = round_record.id
            portfolio_maintenance.round_id = active_round_id
            portfolio_maintenance.round_reviews = []
            logger.info(f"🔥 第 {iteration} 轮开始 | 议题: {topic}")
            logger.info("RESEARCH_ROUND_STARTED round_id=%s", active_round_id)
            print(f"\n{'='*60}")
            print(f"🔥 第 {iteration} 轮 | 议题: {topic}")
            print(f"{'='*60}")
            if topic != base_topic:
                print(
                    "🎯 资金部署优先：当前存在重大操作性现金缺口，"
                    "本轮先比较可部署候选；不降低证据、投票、实时行情或交易时段门槛"
                )

            # 先验证到期预测，再把最新结果和旧结论注入本轮。
            try:
                # Existing holdings are reviewed before any new-research work.
                # This keeps lifecycle exits and redeployment ahead of candidate
                # discovery while still requiring a fresh quote at actual fill time.
                pre_round_position_reviews = await simulation.review_open_positions(
                    round_id=active_round_id,
                )
                await round_coordinator.record_event(
                    active_round_id,
                    "PreResearchPortfolioLifecycleReviewed",
                    {
                        "position_count": len(pre_round_position_reviews),
                        "outcomes": [
                            {
                                "ticker": item.get("ticker"),
                                "action": item.get("action"),
                                "reason": item.get("reason"),
                            }
                            for item in pre_round_position_reviews
                        ],
                    },
                )
                t0 = datetime.now()
                learning_engine = LearningEngine(str(db_path))
                logger.info("[diag] validate_pending begin")
                recorder = DecisionRecorder(str(db_path))
                validation_result = await portfolio_maintenance.during(asyncio.wait_for(
                    recorder.validate_pending(max_count=validation_batch_size), timeout=180
                ), context="active_research")
                logger.info(f"[diag] validate_pending done in {(datetime.now()-t0).total_seconds():.1f}s")
                if validation_result.get('validated', 0) > 0:
                    print(f"🔄 本轮验证了 {validation_result['validated']} 条决策")

                # 更新playbook
                t0 = datetime.now()
                logger.info("[diag] update_playbook begin")
                await portfolio_maintenance.during(asyncio.wait_for(learning_engine.update_playbook(), timeout=180), context="active_research")
                logger.info(f"[diag] update_playbook done in {(datetime.now()-t0).total_seconds():.1f}s")

                t0 = datetime.now()
                logger.info("[diag] generate_lessons_prompt begin")
                lessons_prompt = await portfolio_maintenance.during(asyncio.wait_for(
                    learning_engine.generate_lessons_prompt(), timeout=120
                ), context="active_research")
                research_memory_prompt = await portfolio_maintenance.during(asyncio.wait_for(
                    learning_engine.generate_research_memory_prompt(base_topic), timeout=120
                ), context="active_research")
                from sovereign_hall.services.distiller import record_insight_exposure
                await asyncio.to_thread(record_insight_exposure, db_path, active_round_id, research_memory_prompt)
                logger.info(f"[diag] generate_lessons_prompt done in {(datetime.now()-t0).total_seconds():.1f}s")

                t0 = datetime.now()
                logger.info("[diag] get_accuracy_stats begin")
                stats = await portfolio_maintenance.during(asyncio.wait_for(
                    learning_engine.get_accuracy_stats(), timeout=60
                ), context="active_research")
                logger.info(f"[diag] get_accuracy_stats done in {(datetime.now()-t0).total_seconds():.1f}s")
                if stats['total'] > 0:
                    print(f"\n📈 可判定历史预测胜率: {stats['accuracy']:.1%} ({stats['correct']}/{stats['total']})")
                if lessons_prompt:
                    print("📜 已加载历史预测教训与错误画像")
                if research_memory_prompt:
                    print("🧠 已加载同议题旧结论、预测期限和验证结果")

            except asyncio.TimeoutError as e:
                logger.error(f"加载历史教训/验证超时: {e}")
                lessons_prompt = ""
                research_memory_prompt = ""
            except Exception as e:
                logger.exception(f"加载历史教训/验证失败: {e}")
                lessons_prompt = ""
                research_memory_prompt = ""
            await round_coordinator.advance(
                active_round_id,
                ResearchRoundStatus.MEMORY_LOADED,
                event_type="HistoricalMemoryLoaded",
                payload={
                    "lessons_loaded": bool(lessons_prompt),
                    "topic_memory_loaded": bool(research_memory_prompt),
                },
            )

            try:
                # 阶段1：按需搜索（先检查本地数据是否足够）
                # 检查 VectorDB 中是否有相关数据
                existing_docs = []
                try:
                    t0 = datetime.now()
                    logger.info(f"[diag] vector_db.search begin topic={topic!r}")
                    existing_docs = await portfolio_maintenance.during(asyncio.wait_for(
                        vector_db.search(topic, top_k=20, llm_client=llm), timeout=120
                    ), context="active_research")
                    logger.info(
                        f"[diag] vector_db.search done in {(datetime.now()-t0).total_seconds():.1f}s, "
                        f"got {len(existing_docs)} docs"
                    )
                except asyncio.TimeoutError:
                    logger.error(f"向量检索超时 (120s): topic={topic!r}")
                    existing_docs = []
                except Exception as e:
                    logger.warning(f"向量检索失败: {e}")
                    existing_docs = []

                if args.local_only:
                    print(
                        f"\n📚 阶段1：local-only 使用本地数据 "
                        f"({len(existing_docs)} 条相关文档)；禁止资料联网"
                    )
                    docs = existing_docs
                # 强制定期搜索新数据（默认每轮刷新，避免本地缓存让每轮 token 过低）
                # 避免一直用旧缓存导致空转
                force_search_due = bool(force_search_interval and iteration % force_search_interval == 0)
                should_force_search = (
                    not existing_docs or
                    len(existing_docs) < 10 or
                    force_search_due
                )

                if args.local_only:
                    pass
                elif should_force_search and not existing_docs:
                    print(f"\n📚 阶段1：本地数据不足，进行搜索补充...")
                    docs = await portfolio_maintenance.during(stage1_mass_search(
                        llm,
                        spiders,
                        topic,
                        query_count=search_query_count,
                        round_coordinator=round_coordinator,
                        round_id=active_round_id,
                    ), context="active_research")
                    round_search_audit = dict(
                        getattr(spiders, "last_round_search_audit", {}) or {}
                    )
                    round_search_availability = str(
                        round_search_audit.get("availability_status")
                        or "empty_without_provider_diagnostics"
                    )
                elif existing_docs and len(existing_docs) >= 10 and not force_search_due:
                    print(f"\n📚 阶段1：使用本地数据 ({len(existing_docs)} 条相关文档)")
                    docs = existing_docs
                else:
                    print(f"\n📚 阶段1：定期更新数据 (每 {force_search_interval or 'N'} 轮强制搜索)")
                    docs = await portfolio_maintenance.during(stage1_mass_search(
                        llm,
                        spiders,
                        topic,
                        query_count=search_query_count,
                        round_coordinator=round_coordinator,
                        round_id=active_round_id,
                    ), context="active_research")
                    round_search_audit = dict(
                        getattr(spiders, "last_round_search_audit", {}) or {}
                    )
                    round_search_availability = str(
                        round_search_audit.get("availability_status")
                        or "empty_without_provider_diagnostics"
                    )
                    if not docs and existing_docs:
                        if round_search_availability in SEARCH_PIPELINE_FAILURE_STATUSES:
                            # When all providers fail, use local data as stale fallback
                            # but mark it clearly so downstream decisions know it's not fresh
                            logger.warning(
                                "阶段1：联网研究在资料获取前失败 (%s)；"
                                "使用%s条旧本地资料作为降级备份（标记为陈旧数据）",
                                round_search_availability,
                                len(existing_docs),
                            )
                            print(
                                "⚠️ 联网研究来源暂时不可用；使用本地历史资料作为降级备份\n"
                                "   （已标记为陈旧数据，决策将相应保守）"
                            )
                            # Use local docs but mark them as stale
                            docs = existing_docs
                            for doc in docs:
                                if hasattr(doc, 'metadata') and isinstance(doc.metadata, dict):
                                    doc.metadata['data_quality'] = 'stale_fallback'
                                    doc.metadata['fallback_reason'] = round_search_availability
                        else:
                            logger.warning(
                                "阶段1：外部搜索返回0篇，回退使用本地数据 %s 条，避免后续阶段空转",
                                len(existing_docs),
                            )
                            print(f"⚠️ 外部搜索返回0篇，回退使用本地数据 ({len(existing_docs)} 条)")
                            docs = existing_docs
                    elif docs and existing_docs:
                        seen_doc_keys = {
                            (getattr(doc, "url", "") or getattr(doc, "id", "") or getattr(doc, "doc_id", ""))
                            for doc in docs
                        }
                        added_local_docs = 0
                        for doc in existing_docs:
                            doc_key = getattr(doc, "url", "") or getattr(doc, "id", "") or getattr(doc, "doc_id", "")
                            if doc_key and doc_key not in seen_doc_keys:
                                docs.append(doc)
                                seen_doc_keys.add(doc_key)
                                added_local_docs += 1
                            if len(docs) >= max(10, search_query_count):
                                break
                        if added_local_docs:
                            logger.info("阶段1：搜索结果较少时追加本地数据 %s 条", added_local_docs)

                research_source_failure = bool(
                    round_search_availability in SEARCH_PIPELINE_FAILURE_STATUSES
                )
                used_local_fallback = research_source_failure and bool(docs)
                if research_source_failure:
                    # SearchQueriesValidated already contains the exact provider
                    # counters.  This named event makes the earliest failed
                    # stage explicit without stopping lifecycle/pending replay.
                    await round_coordinator.record_event(
                        active_round_id,
                        "ResearchSourceUnavailable",
                        {
                            "failure_mode": round_search_availability,
                            "submitted_query_count": int(
                                round_search_audit.get("submitted_query_count") or 0
                            ),
                            "provider_accepted_count": int(
                                round_search_audit.get("provider_accepted_count") or 0
                            ),
                            "result_document_count": int(
                                round_search_audit.get("result_document_count") or 0
                            ),
                            "provider_health": dict(
                                round_search_audit.get("provider_health") or {}
                            ),
                            "local_fallback_used": used_local_fallback,
                            "local_fallback_count": len(docs) if used_local_fallback else 0,
                            "next_action": (
                                "continue_with_stale_data" if used_local_fallback
                                else "retry_network_research_next_round"
                            ),
                        },
                    )

                # 保存文档
                if docs:
                    external_docs = [
                        doc for doc in docs
                        if getattr(doc, "source", "") != "obsidian_wiki"
                        and not str(getattr(doc, "id", "") or getattr(doc, "doc_id", "")).startswith("wiki:")
                    ]
                    skipped_docs = len(docs) - len(external_docs)
                    t0 = datetime.now()
                    logger.info(f"[diag] save_docs begin: external={len(external_docs)} skipped={skipped_docs}")
                    sys.stdout.flush()
                    saved_docs = 0
                    # 先保存到数据库（批量单事务，避免每条 WAL fsync）
                    try:
                        saved_docs = await portfolio_maintenance.during(asyncio.wait_for(
                            db_service.add_documents_batch(external_docs, freeze_editions=True),
                            timeout=120,
                        ), context="active_research")
                    except asyncio.TimeoutError:
                        logger.warning(f"批量保存文档超时 (120s): external={len(external_docs)}")
                    except Exception as e:
                        logger.warning(f"批量保存文档失败: {e}")

                    # 批量添加到 VectorDB（带 embedding）
                    wiki_docs = bounded_sync_index_batch(
                        external_docs,
                        wiki_ingest_max_docs,
                    )
                    deferred_wiki_docs = len(external_docs) - len(wiki_docs)
                    logger.info(
                        "[diag] add_documents_batch begin: sync=%s deferred_to_sqlite_lazy_migration=%s",
                        len(wiki_docs),
                        deferred_wiki_docs,
                    )
                    try:
                        vector_saved = await portfolio_maintenance.during(asyncio.wait_for(
                            vector_db.add_documents_batch(wiki_docs, llm_client=llm),
                            timeout=600,
                        ), context="active_research")
                    except asyncio.TimeoutError:
                        logger.error(f"[diag] add_documents_batch timeout (600s), vector_saved=0")
                        vector_saved = 0
                    except Exception as e:
                        logger.error(f"[diag] add_documents_batch failed: {e}")
                        vector_saved = 0
                    logger.info(f"[diag] save_docs done in {(datetime.now()-t0).total_seconds():.1f}s, "
                                f"DB={saved_docs}, Wiki={vector_saved}, DroppedFromWikiBatch={deferred_wiki_docs}")

                    print(
                        f"   ✅ 文档已保存 (DB新增: {saved_docs}, Wiki同步: {vector_saved}, "
                        f"Wiki延后懒迁移: {deferred_wiki_docs}, 跳过本地派生: {skipped_docs})"
                    )
                resolved_lineage = await db_service.resolve_document_lineage(docs)
                from sovereign_hall.core.config import get_config
                lineage_limit = max(
                    1,
                    int(
                        get_config()
                        .get("database", {})
                        .get("max_round_document_links", 300)
                    ),
                )
                docs, linked_document_ids, lineage_audit = (
                    bound_round_source_lineage(
                        docs,
                        resolved_lineage,
                        lineage_limit,
                    )
                )
                if lineage_audit["untraceable_document_count"]:
                    logger.warning(
                        "阶段1：排除 %s/%s 条无法回链 SQLite 原始资料的派生文档",
                        lineage_audit["untraceable_document_count"],
                        lineage_audit["presented_document_count"],
                    )
                if lineage_audit["capacity_excluded_document_count"]:
                    logger.warning(
                        "阶段1：来源硬门保留 %s/%s 条完整可追溯资料、%s/%s 个 canonical links；"
                        "容量排除 %s 条资料后继续研究，不再令整轮失败",
                        lineage_audit["traceable_document_count"],
                        lineage_audit["resolved_document_count"],
                        len(linked_document_ids),
                        lineage_audit["resolved_source_count_before_limit"],
                        lineage_audit["capacity_excluded_document_count"],
                    )
                await round_coordinator.persist_sources(
                    active_round_id,
                    document_ids=linked_document_ids,
                    presented_document_count=lineage_audit[
                        "presented_document_count"
                    ],
                    resolved_document_count=lineage_audit[
                        "resolved_document_count"
                    ],
                    traceable_document_count=lineage_audit[
                        "traceable_document_count"
                    ],
                    untraceable_document_count=lineage_audit[
                        "untraceable_document_count"
                    ],
                    capacity_excluded_document_count=lineage_audit[
                        "capacity_excluded_document_count"
                    ],
                    resolved_source_count_before_limit=lineage_audit[
                        "resolved_source_count_before_limit"
                    ],
                )
                # Include both immutable source editions and the ordered texts actually
                # presented (which can include derived wiki pages).
                import hashlib as _hashlib
                import json as _json

                input_payload = {
                    "version": 2,
                    "source_versions": await db_service.document_version_manifest(linked_document_ids),
                    "presented_texts": [_hashlib.sha256(doc.content.encode()).hexdigest() for doc in docs],
                    "policy_snapshot_id": policy_snapshot_id,
                    "prompt_version": "run_discussion_canonical_v1",
                }
                input_package_hash = _hashlib.sha256(
                    _json.dumps(
                        input_payload,
                        ensure_ascii=False,
                        sort_keys=True,
                        separators=(",", ":"),
                    ).encode("utf-8")
                ).hexdigest()
                await round_coordinator.record_event(
                    active_round_id,
                    "ResearchInputFrozen",
                    {
                        "input_package_hash": input_package_hash,
                        "manifest": input_payload,
                        "linked_document_count": len(linked_document_ids),
                        "policy_snapshot_id": policy_snapshot_id,
                    },
                )

                redeployment_context = (
                    await simulation.format_redeployment_learning_context()
                    if hasattr(simulation, "format_redeployment_learning_context")
                    else ""
                )
                historical_learning_context = "\n\n".join(
                    part for part in (lessons_prompt, research_memory_prompt) if part
                )
                stage2_diagnostic_context = ""
                if hasattr(db_service, "get_recent_research_stage_diagnostics"):
                    try:
                        stage2_diagnostic_context = format_stage2_diagnostic_context(
                            await db_service.get_recent_research_stage_diagnostics(
                                stage="stage2",
                                limit=5,
                            )
                        )
                    except Exception as diagnostic_error:
                        logger.warning(
                            "读取阶段2诊断记忆失败，不阻塞联网研究: %s",
                            diagnostic_error,
                        )
                if stage2_diagnostic_context:
                    historical_learning_context = "\n\n".join(
                        part
                        for part in (
                            historical_learning_context,
                            stage2_diagnostic_context,
                        )
                        if part
                    )
                prompt_lessons = build_lessons_with_heuristic_context(
                    historical_learning_context,
                    redeployment_context=redeployment_context,
                )
                prompt_lessons = portfolio_choice_context(research_assets, account_as_of) + '\n\n' + prompt_lessons

                # 阶段2：深度研报 → 提案
                proposals = await portfolio_maintenance.during(stage2_deep_research(
                    llm,
                    docs,
                    topic,
                    db_service,
                    lessons_prompt=prompt_lessons,
                    round_id=active_round_id,
                ), context="active_research")
                proposals = dedupe_proposals(proposals)
                rejection_memory = (
                    await simulation.get_candidate_rejection_memory(limit=100)
                    if hasattr(simulation, "get_candidate_rejection_memory")
                    else []
                )
                proposals, repeated_candidate_rejections = filter_repeated_rejection_proposals(
                    proposals,
                    rejection_memory,
                )
                lot_rejections: List[Dict[str, Any]] = []
                if proposals and hasattr(simulation, "screen_proposal_lot_feasibility"):
                    proposals, lot_rejections = (
                        await simulation.screen_proposal_lot_feasibility(
                            proposals, round_id=active_round_id)
                    )
                    await record_proposal_lot_screening_event(
                        round_coordinator,
                        active_round_id,
                        lot_rejections,
                    )
                    repeated_candidate_rejections.extend(lot_rejections)
                    if lot_rejections:
                        logger.warning(
                            "投委会前整手可行性筛选移除%s个候选: %s",
                            len(lot_rejections),
                            ", ".join(
                                str(item.get("ticker") or "")
                                for item in lot_rejections
                            ),
                        )
                        print(
                            "   🧮 整手可行性硬门: "
                            + ", ".join(
                                f"{item['ticker']}(参考价>"
                                f"{float(item.get('max_executable_quote') or 0):.4f})"
                                for item in lot_rejections
                            )
                        )
                if repeated_candidate_rejections:
                    print(
                        "   🧱 重复候选硬门: "
                        + ", ".join(
                            f"{item['ticker']}({item['code']})"
                            for item in repeated_candidate_rejections
                        )
                    )
                for proposal in proposals:
                    try:
                        proposal["round_id"] = active_round_id
                        proposal["proposal_id"] = await db_service.add_proposal(
                            proposal,
                            round_id=active_round_id,
                        )
                    except Exception as e:
                        logger.warning(f"保存提案失败: {e}")

                # 阶段3：投委会讨论
                logger.info(f"开始阶段3投委会审议，提案数: {len(proposals)}")
                if proposals:
                    from sovereign_hall.services.issuer_acquisition import supplement_proposals
                    if not args.local_only:
                        supplement = await portfolio_maintenance.during(
                            supplement_proposals(proposals, db_service, active_round_id),
                            context="active_research")
                        prompt_lessons += "\n" + supplement
                    await round_coordinator.advance(
                        active_round_id,
                        ResearchRoundStatus.PROPOSALS_EXTRACTED,
                        event_type="ProposalsExtracted",
                        payload={"proposal_count": len(proposals)},
                    )
                    try:
                        async def persist_committee_decision(
                            decision: Dict[str, Any],
                        ) -> None:
                            await simulation.record_committee_outcomes(
                                [decision],
                                source="run_discussion",
                                round_id=active_round_id,
                                append_round_events=True,
                            )

                        discussions, decisions = await portfolio_maintenance.during(stage3_ic_discussion(
                            llm,
                            spiders,
                            proposals,
                            topic,
                            lessons_prompt=prompt_lessons,
                            round_id=active_round_id,
                            decision_callback=persist_committee_decision,
                            committee_store=committee_store,
                            comparison_account=(await simulation.calculate_assets() if
                                getattr(llm, 'settings', {}).get('decision_comparison_capture_dir') else None),
                        ), context="active_research")
                        logger.info(f"阶段3完成，讨论长度: {len(discussions)}, 决策数: {len(decisions)}")
                    except Exception as e:
                        logger.error(f"阶段3失败: {e}", exc_info=True)
                        raise
                    await round_coordinator.advance(
                        active_round_id,
                        ResearchRoundStatus.COMMITTEE_DECIDED,
                        event_type="CommitteeDecisionsRecorded",
                        payload={"decision_count": len(decisions)},
                    )
                    await round_coordinator.advance(
                        active_round_id,
                        ResearchRoundStatus.PREDICTIONS_RECORDED,
                        event_type="PredictionsRecorded",
                        payload={
                            "prediction_count": sum(
                                bool(item.get("prediction_id")) for item in decisions
                            )
                        },
                    )
                else:
                    discussions, decisions = "", []
                    if repeated_candidate_rejections:
                        # Stage 2 did produce one or more evidence candidates,
                        # but every candidate was removed by an auditable hard
                        # gate.  Keep the round non-terminal until the
                        # simulation read model records the exact rejection;
                        # writing no_evidence here used to create a canonical
                        # terminal that contradicted RoundCompleted.
                        await round_coordinator.record_event(
                            active_round_id,
                            "CandidatePipelineRejectedAll",
                            {
                                "rejection_count": len(
                                    repeated_candidate_rejections
                                ),
                                "codes": sorted(
                                    {
                                        str(item.get("code") or "unknown")
                                        for item in repeated_candidate_rejections
                                    }
                                ),
                                "tickers": sorted(
                                    {
                                        str(item.get("ticker") or "")
                                        for item in repeated_candidate_rejections
                                        if str(item.get("ticker") or "")
                                    }
                                ),
                            },
                        )
                    elif not research_source_failure:
                        await round_coordinator.advance(
                            active_round_id,
                            ResearchRoundStatus.NO_EVIDENCE,
                            event_type="NoEvidenceTerminal",
                            payload={"source_count": len(docs), "proposal_count": 0},
                            terminal_code="no_evidence",
                            terminal_reason="阶段2没有形成满足证据约束的结构化提案",
                        )
                    else:
                        await round_coordinator.record_event(
                            active_round_id,
                            "NoProposalBecauseResearchSourceFailed",
                            {
                                "failure_mode": round_search_availability,
                                "proposal_count": 0,
                                "local_fallback_used": False,
                            },
                        )

                # 投委会原始讨论是独立记忆，不依赖后续综合结论是否成功。
                proposal_by_ticker = {
                    str(item.get("ticker") or "").strip().upper(): item
                    for item in proposals
                }
                for decision in decisions:
                    ticker_key = str(decision.get("ticker") or "").strip().upper()
                    proposal = proposal_by_ticker.get(ticker_key, {})
                    try:
                        from sovereign_hall.utils import generate_id
                        await db_service.add_meeting_record(
                            meeting_id=str(
                                decision.get("meeting_id") or generate_id("meeting")
                            ),
                            proposal_id=str(proposal.get("proposal_id") or ""),
                            ticker=ticker_key,
                            decision=str(decision.get("direction") or "hold"),
                            discussion=str(decision.get("discussion_excerpt") or "")[:24000],
                            vote_details={
                                "summary": decision.get("vote_summary"),
                                "margin": decision.get("vote_margin"),
                                "vote_count": decision.get("vote_count"),
                                "valid_vote_count": decision.get("parsed_vote_count"),
                                "quorum_required": decision.get("vote_quorum_required"),
                                "quorum_met": decision.get("vote_quorum_met"),
                                "review_depth": decision.get("review_depth"),
                                "individual_votes": decision.get("individual_votes") or [],
                                "directional_vote_count": decision.get("directional_vote_count"),
                                "directional_quorum_required": decision.get("directional_quorum_required"),
                                "directional_quorum_met": decision.get("directional_quorum_met"),
                                "evidence_gaps": decision.get("evidence_gaps") or [],
                                "question_resolution": decision.get("question_resolution"),
                                "reconsider_if": decision.get("reconsider_if") or [],
                                "deadlock_review": decision.get("deadlock_review") or {},
                                "initial_committee_decision": (
                                    decision.get("initial_committee_decision") or {}
                                ),
                            },
                            action_items=[
                                f"验证窗口: {int(decision.get('expected_days') or 30)}天",
                                f"止损: {decision.get('stop_loss')}",
                                f"止盈: {decision.get('take_profit')}",
                                *(
                                    ["补证: " + "；".join(decision.get("evidence_gaps") or [])]
                                    if decision.get("evidence_gaps")
                                    else []
                                ),
                                *(
                                    ["重审条件: " + "；".join(decision.get("reconsider_if") or [])]
                                    if decision.get("reconsider_if")
                                    else []
                                ),
                            ],
                            round_id=active_round_id,
                        )
                    except Exception as e:
                        logger.warning("保存投委会会议记忆失败 %s: %s", ticker_key, e)

                # 阶段4：综合结论
                conclusion_data = await portfolio_maintenance.during(stage4_final_conclusion(
                    llm,
                    discussions,
                    decisions,
                    topic,
                    memory_prompt=prompt_lessons,
                ), context="active_research")

                # 保存结论（包含结构化数据）
                primary_decision = decisions[0] if decisions else {}
                await db_service.save_report_conclusion(
                    question=base_topic,
                    conclusion=conclusion_data.get('conclusion', ''),
                    ticker=conclusion_data.get('key_ticker', ''),
                    position=float(primary_decision.get("target_position") or 0.0),
                    stop_loss=float(primary_decision.get("stop_loss") or 0.0),
                    take_profit=float(primary_decision.get("take_profit") or 0.0),
                    holding_period=str(primary_decision.get("expected_days") or ""),
                    confidence=conclusion_data.get('confidence', 0.5),
                    key_points=json.dumps(
                        {
                            "direction": primary_decision.get("direction"),
                            "thesis": primary_decision.get("thesis"),
                            "vote_summary": primary_decision.get("vote_summary"),
                            "vote_margin": primary_decision.get("vote_margin"),
                            "research_objective": topic,
                        },
                        ensure_ascii=False,
                        default=str,
                    ),
                    risks=json.dumps(
                        primary_decision.get("risk_flags") or [],
                        ensure_ascii=False,
                        default=str,
                    ),
                    round_id=active_round_id,
                )
                await db_service.save_reflection_summary(
                    question=base_topic,
                    previous_conclusions=research_memory_prompt[:8000],
                    reflection_text=(
                        (
                            "本轮联网资料源在证据获取前失败；旧本地资料未冒充本轮新证据。"
                            "逐仓复核和模拟执行链路仍完成收尾，下轮继续联网重试。"
                        )
                        if research_source_failure
                        else "本轮使用新检索资料经过独立分析、交叉质疑、反事实修正和投票后形成结论。"
                    ),
                    verification_results=json.dumps(
                        {
                            "decision_count": len(decisions),
                            "proposal_count": len(proposals),
                            "vote_quorum": primary_decision.get("vote_quorum_met"),
                        },
                        ensure_ascii=False,
                    ),
                    adjusted_conclusion=conclusion_data.get('conclusion', '')[:12000],
                    lessons_learned=lessons_prompt[:8000],
                    round_id=active_round_id,
                )

                # 💰 每日投资模拟：只消费投委会裁决后的结构化决策
                try:
                    if continuous_evaluation is not None:
                        await asyncio.wait_for(continuous_evaluation.capture_round(active_round_id, decisions), timeout=30)
                except Exception as evaluation_error:
                    logger.exception("Forward comparison blocked; production continues: %s", evaluation_error)
                maintained_count = len(portfolio_maintenance.round_reviews)
                simulation_result = await run_committee_approved_simulation(
                    simulation,
                    market_data,
                    llm,
                    decisions,
                    initial_rejections=repeated_candidate_rejections,
                    round_id=active_round_id,
                    round_coordinator=round_coordinator,
                    pre_reviewed_positions=pre_round_position_reviews + list(portfolio_maintenance.round_reviews),
                    portfolio_maintenance=portfolio_maintenance,
                    proposal_reference_quotes={
                        simulation._normalize_ticker(proposal["ticker"]): proposal["screening_quote"]
                        for proposal in proposals if proposal.get("screening_quote")
                    },
                )
                late_reviews = portfolio_maintenance.round_reviews[maintained_count:]
                if late_reviews:
                    simulation_result["terminal"] = "filled"
                    for key in ("fills", "cycle_fills"):
                        simulation_result[key] = int(simulation_result.get(key) or 0) + len(late_reviews)
                    for action, key in (("buy", "entry_fills"), ("sell", "exit_fills")):
                        simulation_result[key] = int(simulation_result.get(key) or 0) + sum(
                            (item.get("execution") or {}).get("action") == action for item in late_reviews)
                    simulation_result["assets"] = await simulation.calculate_assets()
                    simulation_result["performance"] = await simulation.get_performance_metrics()
                current_round = await round_coordinator.get(active_round_id)
                terminal_map = {
                    "market_closed_pending": ResearchRoundStatus.MARKET_CLOSED_PENDING,
                    "execution_rejected": ResearchRoundStatus.EXECUTION_REJECTED,
                    "committee_hold": ResearchRoundStatus.COMMITTEE_HOLD,
                    "filled": ResearchRoundStatus.FILLED,
                    "no_evidence": ResearchRoundStatus.NO_EVIDENCE,
                }
                terminal_name = str(simulation_result.get("terminal") or "failed")
                if research_source_failure and terminal_name == "no_evidence" and not used_local_fallback:
                    # The round failed before evidence existed and we have no local fallback.
                    # A real fill, pending market ruling, or execution rejection remains a
                    # stronger operational terminal and is never rewritten.
                    terminal_name = "failed"
                target_terminal_status = terminal_map.get(
                    terminal_name,
                    ResearchRoundStatus.FAILED,
                )
                if (
                    current_round
                    and current_round.status != ResearchRoundStatus.NO_EVIDENCE
                    and current_round.status != target_terminal_status
                ):
                    if target_terminal_status == ResearchRoundStatus.FAILED:
                        failure_mode = (
                            round_search_availability if research_source_failure
                            else "committee_incomplete"
                        )
                        failure_reason = (
                            "研究轮失败：联网资料源不可用；"
                            f"failure_mode={round_search_availability}; "
                            f"{'已使用本地历史资料作为降级备份' if used_local_fallback else '旧本地资料未作为本轮新证据'}"
                            if research_source_failure else
                            "研究轮失败：投委会有效终票未达法定人数；"
                            "failure_mode=committee_incomplete; "
                            "保留缺席/无效席位及原始回答，下一轮重新审议"
                        )
                        await round_coordinator.fail(
                            active_round_id,
                            code="failed",
                            reason=failure_reason,
                            payload={
                                "failure_mode": failure_mode,
                                "search_audit": round_search_audit,
                                "local_fallback_used": used_local_fallback,
                                "simulation_terminal_before_override": simulation_result.get("terminal"),
                                "committee_decision_ids": [
                                    item.get("decision_id") for item in decisions
                                ],
                            },
                        )
                    else:
                        await round_coordinator.advance(
                            active_round_id,
                            target_terminal_status,
                            event_type="SimulationPipelineTerminal",
                            payload={
                                "terminal": terminal_name,
                                "fills": simulation_result.get("fills", 0),
                                "replay_fills": simulation_result.get("replay_fills", 0),
                                "cycle_fills": simulation_result.get("cycle_fills", 0),
                                "pending": simulation_result.get("pending", 0),
                                "candidate_count": simulation_result.get("candidate_count", 0),
                            },
                            terminal_code=terminal_name,
                            terminal_reason=(
                                "模拟投资管线已持久化明确终态；"
                                f"fills={simulation_result.get('fills', 0)}"
                            ),
                        )
                if target_terminal_status != ResearchRoundStatus.FAILED:
                    await round_coordinator.advance(
                        active_round_id,
                        ResearchRoundStatus.REFLECTED,
                        event_type="RoundReflectionPersisted",
                        payload={"reflection_saved": True},
                    )
                    await round_coordinator.advance(
                        active_round_id,
                        ResearchRoundStatus.COMPLETED,
                        event_type="RoundCompleted",
                        payload={
                            "simulation_terminal": terminal_name,
                            "fills": simulation_result.get("fills", 0),
                            "replay_fills": simulation_result.get("replay_fills", 0),
                            "cycle_fills": simulation_result.get("cycle_fills", 0),
                        },
                    )

                # A source-stage failure is not a completed topic.  Leaving it
                # out of this set lets the scheduler retry after the normal
                # recent-topic cooldown instead of treating outage as success.
                if target_terminal_status != ResearchRoundStatus.FAILED:
                    completed_topics.add(base_topic)
                    save_completed_topics(completed_topics)

                # 打印结论
                print("\n" + "="*60)
                print("📋 综合结论")
                print("="*60)
                print(conclusion_data.get('conclusion', '')[:1500])
                print("="*60)

            except KeyboardInterrupt:
                await round_coordinator.fail(
                    active_round_id,
                    code="failed",
                    reason="研究轮失败：用户中断",
                )
                raise
            except asyncio.CancelledError:
                print(f"\n⚠️ 任务被取消，保存进度...")
                # The outer runner guard knows whether cancellation came from
                # SIGTERM and owns the single durable terminal.  Persisting a
                # generic failure here made the later SIGTERM write a no-op,
                # losing the exact shutdown cause from the append-only event.
                raise
            except Exception as e:
                print(f"\n❌ 本轮错误: {e}")
                logger.exception(
                    "RESEARCH_ROUND_FAILED round_id=%s",
                    active_round_id,
                )
                await round_coordinator.fail(
                    active_round_id,
                    code="failed",
                    reason=f"研究轮失败：管线异常：{e}",
                )

            # 统计
            portfolio_maintenance.round_id = None
            portfolio_maintenance.round_reviews = []
            round_time = (datetime.now() - round_start).total_seconds()
            total_time = (datetime.now() - start_time).total_seconds()
            llm_stats = llm.get_stats()
            if "models" in llm_stats:
                logger.info("MODEL_COLLABORATION_USAGE %s", json.dumps({
                    "models": llm_stats["models"],
                    "review_calls_today": llm_stats["review_calls_today"],
                    "review_daily_limit": llm_stats["review_daily_limit"],
                }, ensure_ascii=False))
            round_llm_stats = _llm_stats_delta(llm_stats, round_start_stats)

            final_round = await round_coordinator.get(active_round_id)
            round_completed = bool(
                final_round
                and final_round.status == ResearchRoundStatus.COMPLETED
            )
            has_operational_result = round_has_operational_result(
                final_round,
                simulation_result,
            )

            if has_operational_result:
                if empty_rounds > 0:
                    cycle_fills = int(simulation_result.get("cycle_fills") or 0)
                    if cycle_fills > 0:
                        logger.info(
                            "恢复生产活动，新增可审计模拟成交%s笔 "
                            "(current_round=%s pending_replay=%s); "
                            "研究终态=%s",
                            cycle_fills,
                            simulation_result.get("fills", 0),
                            simulation_result.get("replay_fills", 0),
                            final_round.terminal_code if final_round else "missing",
                        )
                    else:
                        logger.info(
                            "恢复搜索，成功获取%s篇文档和%s个提案",
                            len(docs),
                            len(proposals),
                        )
                empty_rounds = 0
            else:
                empty_rounds += 1
                logger.warning(f"第{iteration}轮无有效结果 (连续{empty_rounds}轮)")

            # 更新持久化统计
            if round_completed:
                persistence.increment_rounds()
                persistence.add_topic(base_topic)
                persistence.add_time(round_time)
                persistence.increment_proposals(len(proposals))
            else:
                logger.error(
                    "研究轮未完成，不计入完成轮次: round_id=%s status=%s",
                    active_round_id,
                    final_round.status.value if final_round else "missing",
                )

            stats_msg = (
                f"⏱️  本轮用时: {round_time:.1f}秒 | "
                f"本轮Token: {format_token_breakdown(round_llm_stats)} | "
                f"累计Token: {format_token_breakdown(llm_stats)} | "
                f"本轮成本: {format_cost_breakdown(round_llm_stats)} | "
                f"累计成本: {format_cost_breakdown(llm_stats)}"
            )
            logger.info(stats_msg)
            try:
                maintenance_report = await portfolio_maintenance.during(
                    storage_governor.after_round(), context="after_round_storage")
                logger.info("Storage maintenance after round: %s", maintenance_report)
            except Exception as maintenance_error:
                logger.warning("轮后存储整理失败，下轮将重试: %s", maintenance_error)
            db_fd_count = count_open_file_handles(db_path)
            if db_fd_count > 5:
                logger.warning("SQLite fd count is high: %s handles open for %s", db_fd_count, db_path)
            elif db_fd_count >= 0:
                logger.debug("SQLite fd count: %s", db_fd_count)
            print(f"\n⏱️  本轮用时: {round_time:.1f}秒")
            print(f"🔥  本轮Token: {format_token_breakdown(round_llm_stats)}")
            print(f"🔥  累计Token: {format_token_breakdown(llm_stats)}")
            print(f"🚀  峰值Token速率: {llm_stats.get('peak_token_rate', '0/s')}")
            print(f"📊  平均Token速率: {llm_stats.get('avg_token_rate', '0/s')}")
            print(f"💰  本轮成本: {format_cost_breakdown(round_llm_stats)}")
            print(f"💰  累计成本: {format_cost_breakdown(llm_stats)}")
            if daily_budget.budget:
                used_today = daily_budget.used_today(llm_stats.get('total_tokens', 0))
                print(f"🧯 今日Token预算: {format_token(used_today)}/{format_token(daily_budget.budget)}")

            # 根据是否有结果决定休息时间
            if args.once:
                print("\n✅ --once 模式：本轮完成后退出")
                break

            if has_operational_result:
                print(f"\n💤 休息 1 秒后继续...")
                await portfolio_maintenance.sleep(1, context="between_round_wait")
            else:
                # 连续无结果时不要立刻重试——如果是约束导致的（账户余额/整手价格
                # 上限/黑名单），市场情况没变之前再跑也是同样的结果，徒增 LLM
                # 成本和日志噪声。连续空轮到达阈值后进入长休眠，等市场或约束
                # 变化（下一交易日、新报价、外部状态更新）。
                if empty_rounds >= 10:
                    long_pause = min(3600, 300 + 60 * (empty_rounds - 9))
                    print(
                        f"\n💤 连续 {empty_rounds} 轮无可执行提案（约束/候选不足），"
                        f"进入长休眠 {long_pause} 秒等待市场变化..."
                    )
                    logger.warning(
                        "连续%s轮无可执行提案，长休眠%s秒避免空转",
                        empty_rounds,
                        long_pause,
                    )
                    await sleep_with_metabolism(storage_governor, long_pause, context="empty_round_backoff",
                                                portfolio_maintenance=portfolio_maintenance)
                else:
                    wait_time = min(10, 2 ** (empty_rounds - 1))
                    print(
                        f"\n💤 本轮无可执行提案，休息 {wait_time} 秒后继续..."
                    )
                    await portfolio_maintenance.sleep(wait_time, context="empty_round_wait")

    except asyncio.CancelledError:
        if active_round_id:
            try:
                await asyncio.shield(
                    persist_sigterm_round_terminal(
                        round_coordinator,
                        active_round_id,
                    )
                )
            except Exception:
                logger.exception(
                    "Failed to persist SIGTERM terminal for round_id=%s",
                    active_round_id,
                )
        raise
    except KeyboardInterrupt:
        print(f"\n\n{'='*60}")
        print("🛑 已停止")
        print(f"{'='*60}")
        print(f"完成轮次: {iteration}")
        # 打印最终统计
        llm_stats = llm.get_stats()
        print(f"\n📊 最终统计:")
        print(f"   累计Token: {format_token_breakdown(llm_stats)}")
        print(f"   峰值Token速率: {llm_stats.get('peak_token_rate', '0/s')}")
        print(f"   平均Token速率: {llm_stats.get('avg_token_rate', '0/s')}")
        print(f"   累计成本: {format_cost_breakdown(llm_stats)}")

    finally:
        # The exit stack drains evaluation before closing its market/account
        # dependencies, then stops maintenance before the research connection.
        logger.info("Canonical loop returning; draining owned resources")


if __name__ == "__main__":
    if cli_args_can_run_without_instance_lock():
        parse_args()
        sys.exit(0)
    try:
        # Maintenance must never stop an active producer just to inspect it.
        # The actual instance lock refuses overlap instead.
        signalled = [] if parse_args().storage_maintenance_only else kill_existing_run_discussion_instances()
        if signalled:
            print(f"   ✅ 已请求 {len(signalled)} 个旧 run_discussion 进程协作退出，继续检查单实例锁")
        with SingleInstanceLock(project_root / "data" / "run_discussion.lock"):
            asyncio.run(run_with_graceful_shutdown(main))
    except RuntimeError as exc:
        logger.error(str(exc))
        print(f"❌ {exc}")
        sys.exit(2)
    except Exception:
        # Persist failures outside an active round as well as console output.
        logger.exception("Canonical runner stopped unexpectedly")
        sys.exit(1)
