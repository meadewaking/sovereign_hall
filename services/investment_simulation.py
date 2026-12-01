"""
🏛️ Sovereign Hall - 投资模拟服务
模拟每日投资操作，记录交易和资产变化
"""

import asyncio
import copy
import json
import logging
import math
import os
from datetime import datetime, time, timedelta
from pathlib import Path
from typing import Any, Dict, List, Optional
from zoneinfo import ZoneInfo

import aiosqlite

from ..core import DATA_DIR
from ..application.execute_simulation_cycle import (
    AtomicSimulationExecutor,
    DailyTradeLimitReached,
    ExecutionRejectionCommitRequest,
    TradeCommitRequest,
    UnquotedExecutionRejectionCommitRequest,
)
from ..domain.common.ids import new_id
from ..domain.portfolio.quote_freshness import is_fresh_quote, retrieved_after
from ..domain.portfolio.costs import CostSchedule
from ..domain.portfolio.instruments import InstrumentProfile, normalize_ticker
from ..domain.portfolio.models import ExecutionIntent
from ..domain.portfolio.execution_policy import ExecutionPolicyLimits, cap_target_position, affordable_lot_quantity
from ..infrastructure.sqlite.migrations import apply_architecture_migrations
from ..infrastructure.sqlite.trading_rules import exchange_date, execution_profile, sellable_shares
from ..services.llm_client import LLMClient
from ..services.heuristic_policy import (
    SIMULATION_RISK_LOSS_THRESHOLD,
    SIMULATION_RISK_MEMORY_DAYS,
    apply_heuristic_risk_cap,
    derive_simulation_risk_memory,
    prepare_candidate_rejection_feedback,
    recent_prediction_observation_count,
    sanitize_candidate_rejection_reason,
)
from ..services.portfolio_policy import deployment_status, position_limits, review_position
from ..services.reward_policy import MAX_DAILY_TRADES

logger = logging.getLogger(__name__)


def _execution_defer_code(reason: Any) -> str:
    text = str(reason or "")
    if "非交易日" in text:
        return "non_trading_day"
    if "硬上限" in text or "5 笔" in text:
        return "daily_trade_limit"
    if "交易时段" in text or "闭市" in text:
        return "market_closed"
    return "execution_deferred"


class InvestmentSimulation:
    """投资模拟器"""

    def __init__(self, db_service=None, quote_provider=None, *, risk_context=None):
        self.db_service = db_service
        self.quote_provider = quote_provider
        self.risk_context = risk_context
        self.config = self._load_config()

        # 模拟参数
        self.initial_capital = self.config.get('initial_capital', 10000)
        self.min_unit = self.config.get('min_unit', 100)  # 一手=100股
        self.cost_schedule = CostSchedule.from_mapping(self.config)
        # Compatibility attributes remain read-only mirrors.  All actual cost
        # calculations go through the shared versioned schedule below.
        self.trading_fee = self.cost_schedule.commission_rate
        self.minimum_commission = self.cost_schedule.minimum_commission
        self.stamp_duty = self.cost_schedule.stock_sell_stamp_duty
        self.etf_stamp_duty = self.cost_schedule.etf_sell_stamp_duty
        self.slippage_rate = self.cost_schedule.slippage_rate
        self.cost_model_version = self.cost_schedule.version
        self.execution_mode = str(self.config.get("execution_mode", "simulation")).strip().lower()
        if self.execution_mode not in {"simulation", "paper"}:
            raise RuntimeError("真实交易模式被硬禁用；仅允许 simulation/paper")
        self.target_invested_ratio = float(self.config.get('target_invested_ratio', 1.0))
        self.realtime_quotes_required = bool(self.config.get('realtime_quotes_required', True))
        self.trade_during_market_hours_only = bool(
            self.config.get('trade_during_market_hours_only', True)
        )
        self.max_trade_price_age_days = int(self.config.get('max_trade_price_age_days', 3))
        self.max_realtime_quote_age_seconds = int(
            self.config.get("max_realtime_quote_age_seconds", 120)
        )
        self.stop_loss_pct = float(self.config.get('stop_loss_pct', -0.08))
        self.take_profit_pct = float(self.config.get('take_profit_pct', 0.15))
        self.max_holding_days = int(self.config.get('max_holding_days', 30))
        self.max_daily_trades = int(self.config.get('max_daily_trades', MAX_DAILY_TRADES))
        self.pending_decision_max_age_days = int(
            self.config.get('pending_decision_max_age_days', 7)
        )

        # 当前持仓
        self.positions: Dict[str, Dict] = {}  # {ticker: {shares, avg_cost}}
        self._session_purchases = {}  # in-memory policy fixtures; durable books use fills
        self.cash = self.initial_capital
        self.last_trade_date = None

        # 交易冷却期配置（天）
        self.cooldown_days = 3  # 同一只股票至少隔3天才能再次交易
        self.last_trade_records: Dict[str, str] = {}  # {ticker: last_trade_date isoformat}
        self.risk_memory_loss_threshold = SIMULATION_RISK_LOSS_THRESHOLD
        self.risk_memory_days = SIMULATION_RISK_MEMORY_DAYS

    def _market_data_service(self):
        if self.quote_provider is not None:
            return self.quote_provider
        from .market_data import get_market_data

        return get_market_data()

    def _load_config(self) -> Dict:
        """加载配置"""
        try:
            from ..core.config import get_config
            config = get_config()
            invariant_errors = config.validate_runtime_invariants()
            if invariant_errors:
                raise ValueError("; ".join(invariant_errors))
            return config.get('simulation', {})
        except Exception as exc:
            raise RuntimeError(f"invalid simulation configuration: {exc}") from exc

    async def initialize(self):
        """初始化，从数据库加载上次状态"""
        if not self.db_service:
            return

        try:
            await self.init_tables()
            conn = self.db_service._connection

            # 加载现金
            async with conn.execute(
                "SELECT value FROM system_stats WHERE key = 'simulation_cash'"
            ) as cursor:
                cash_row = await cursor.fetchone()
            if cash_row:
                self.cash = float(cash_row[0])

            # 加载持仓
            async with conn.execute(
                """
                SELECT ticker, shares, avg_cost, opened_at, peak_price,
                       last_mark_price, last_mark_at, last_mark_source,
                       last_reviewed_at, review_status, review_reason,
                       holding_period_days, strategy_stop_loss_pct,
                       strategy_take_profit_pct, failure_conditions, contract_source
                FROM simulation_positions
                """
            ) as cursor:
                async for row in cursor:
                    self.positions[row[0]] = {
                        'shares': row[1],
                        'avg_cost': row[2],
                        'opened_at': row[3],
                        'peak_price': row[4],
                        'last_mark_price': row[5],
                        'last_mark_at': row[6],
                        'last_mark_source': row[7],
                        'last_reviewed_at': row[8],
                        'review_status': row[9],
                        'review_reason': row[10],
                        'holding_period_days': row[11],
                        'strategy_stop_loss_pct': row[12],
                        'strategy_take_profit_pct': row[13],
                        'failure_conditions': row[14],
                        'contract_source': row[15],
                    }

            # 加载上次交易日期
            async with conn.execute(
                "SELECT value FROM system_stats WHERE key = 'last_trade_date'"
            ) as cursor:
                date_row = await cursor.fetchone()
            if date_row:
                self.last_trade_date = datetime.fromisoformat(date_row[0])

            logger.info(f"Simulation initialized: cash={self.cash}, positions={len(self.positions)}")

            # 加载交易记录用于冷却期判断
            await self._load_trade_records_for_cooldown()
            await self._bootstrap_redeployment_state()
        except Exception as e:
            logger.exception("Failed to initialize durable simulation state")
            raise RuntimeError("durable simulation initialization failed") from e

    async def _bootstrap_redeployment_state(self) -> None:
        """Recover an actionable deployment queue after a process restart.

        An empty book needs no quote, so its full cash deployment gap is known
        exactly.  This recovery never invents a price or a trade.
        """
        if not self.db_service or self.positions or self.cash <= 0:
            return
        current = await self.get_redeployment_state()
        if current and current.get("status") not in {"completed", "not_required"}:
            return
        await self._write_redeployment_state(
            status="pending_approved_candidates",
            deployment_gap=self.cash,
            blocker_code="missing_approved_candidates",
            blocker_reason="空仓资金等待投委会批准且可取得实时行情的合格标的",
            next_action="下一轮投委会先消费该队列；成交前重新取得实时行情",
            source="account_state_recovery",
        )

    async def _load_trade_records_for_cooldown(self):
        """加载最近的交易记录，用于冷却期判断"""
        if not self.db_service:
            return

        conn = self.db_service._connection
        # 获取每只股票的最后交易日期。Failure must stop startup; silently
        # dropping cooldown state would weaken a live execution constraint.
        async with conn.execute("""
            SELECT ticker, MAX(traded_at) as last_trade
            FROM simulation_trades
            GROUP BY ticker
        """) as cursor:
            async for row in cursor:
                self.last_trade_records[row[0]] = row[1]

        logger.info(f"Loaded cooldown records: {len(self.last_trade_records)} tickers")

    def is_in_cooldown(self, ticker: str) -> bool:
        """检查股票是否在冷却期内"""
        last_trade = self.last_trade_records.get(ticker)
        if not last_trade:
            return False

        try:
            last_date = datetime.fromisoformat(last_trade)
            days_since = (datetime.now() - last_date).days
            return days_since < self.cooldown_days
        except Exception as exc:
            logger.error(
                "解析最近交易日期失败，安全阻止新增仓位 %s=%r: %s",
                ticker,
                last_trade,
                exc,
            )
            return True

    async def _estimate_trade_assets(
        self,
        ticker: str,
        price: float,
    ) -> tuple[Dict[str, float], float, List[str]]:
        """Value the portfolio from realtime quotes before sizing a simulated trade."""
        assets = await self.calculate_assets()
        return (
            dict(assets.get("position_values") or {}),
            float(assets.get("known_total_assets") or 0.0),
            list(assets.get("missing_price_tickers") or []),
        )

    async def save_state(self):
        """保存状态到数据库"""
        if not self.db_service:
            return

        async with self.db_service.transaction(immediate=True) as conn:
            # 保存现金
            await conn.execute(
                "INSERT OR REPLACE INTO system_stats (key, value, updated_at) VALUES (?, ?, ?)",
                ('simulation_cash', str(self.cash), datetime.now().isoformat())
            )

            # 保存上次交易日期
            if self.last_trade_date:
                await conn.execute(
                    "INSERT OR REPLACE INTO system_stats (key, value, updated_at) VALUES (?, ?, ?)",
                    ('last_trade_date', self.last_trade_date.isoformat(), datetime.now().isoformat())
                )

            # 保存持仓
            for ticker, pos in self.positions.items():
                await conn.execute("""
                    INSERT OR REPLACE INTO simulation_positions (
                        ticker, shares, avg_cost, updated_at, opened_at, peak_price,
                        last_mark_price, last_mark_at, last_mark_source,
                        last_reviewed_at, review_status, review_reason,
                        holding_period_days, strategy_stop_loss_pct,
                        strategy_take_profit_pct, failure_conditions, contract_source
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """, (
                    ticker, pos['shares'], pos['avg_cost'], datetime.now().isoformat(),
                    pos.get('opened_at'), pos.get('peak_price'), pos.get('last_mark_price'),
                    pos.get('last_mark_at'), pos.get('last_mark_source'),
                    pos.get('last_reviewed_at'), pos.get('review_status'), pos.get('review_reason'),
                    pos.get('holding_period_days'), pos.get('strategy_stop_loss_pct'),
                    pos.get('strategy_take_profit_pct'), pos.get('failure_conditions'),
                    pos.get('contract_source'),
                ))

            # 删除不在当前持仓中的股票
            if self.positions:
                placeholders = ','.join(['?' for _ in self.positions])
                await conn.execute(f"""
                    DELETE FROM simulation_positions WHERE ticker NOT IN ({placeholders})
                """, list(self.positions.keys()))
            else:
                await conn.execute("DELETE FROM simulation_positions")

    async def get_redeployment_state(self) -> Dict[str, Any]:
        """Return the durable operational-cash deployment state."""
        if not self.db_service:
            return {}
        conn = self.db_service._connection
        try:
            async with conn.execute(
                """
                SELECT status, deployment_gap, blocker_code, blocker_reason,
                       next_action, source, attempt_count, last_attempt_at,
                       last_candidate_count, last_trade_count,
                       last_entry_trade_count, last_exit_trade_count,
                       last_rejection_counts, rejection_counts_total,
                       created_at, updated_at, completed_at
                FROM simulation_redeployment_state WHERE id = 1
                """
            ) as cursor:
                row = await cursor.fetchone()
            if not row:
                return {}
            result = dict(row)
            for key in ("last_rejection_counts", "rejection_counts_total"):
                raw = result.get(key)
                try:
                    result[key] = json.loads(raw) if raw else {}
                except (TypeError, ValueError, json.JSONDecodeError):
                    result[key] = {}
            raw_blocker_reason = str(result.get("blocker_reason") or "")
            feedback_reason, superseded = sanitize_candidate_rejection_reason(
                raw_blocker_reason
            )
            if superseded:
                result["blocker_reason_audit"] = raw_blocker_reason
                result["blocker_reason"] = feedback_reason or (
                    "最近阻塞仅含已过期的历史价格/止损断言；保留数据库审计，"
                    "下一轮必须重新形成当前证据"
                )
                result["superseded_blocker_reason_fragments"] = superseded
            return result
        except Exception:
            return {}

    async def get_candidate_rejection_memory(self, limit: int = 8) -> List[Dict[str, Any]]:
        """Return durable per-ticker rejection counts for committee feedback.

        This memory records only genuine post-migration simulation attempts.  It
        does not infer or relabel older opaque attempts and never approves a
        candidate by itself.
        """
        if not self.db_service or self.db_service._connection is None:
            return []
        try:
            async with self.db_service._connection.execute(
                """
                SELECT ticker, code, rejection_count, last_reason,
                       first_seen_at, last_seen_at
                FROM simulation_candidate_rejections
                ORDER BY rejection_count DESC, datetime(last_seen_at) DESC, ticker
                LIMIT ?
                """,
                (max(20, int(limit) * 4),),
            ) as cursor:
                rows = [dict(row) async for row in cursor]
            from .market_data import MarketDataService

            supported = [
                row for row in rows
                if MarketDataService.is_supported_ticker(str(row.get("ticker") or ""))
            ][:max(1, int(limit))]
            return prepare_candidate_rejection_feedback(supported)
        except Exception:
            return []

    async def format_lot_infeasible_memory(
        self,
        ceiling: float,
        *,
        days: int = 7,
        limit: int = 20,
    ) -> str:
        """List recently screened tickers whose verified quote still exceeds one-lot capacity."""
        if ceiling <= 0 or not self.db_service or self.db_service._connection is None:
            return ""
        import re
        since = (datetime.now() - timedelta(days=days)).isoformat()
        async with self.db_service._connection.execute(
            """
            SELECT ticker, rejection_count, last_reason, last_seen_at
            FROM simulation_candidate_rejections
            WHERE code = 'proposal_lot_infeasible' AND last_seen_at >= ?
            ORDER BY rejection_count DESC, last_seen_at DESC
            """,
            (since,),
        ) as cursor:
            rows = [dict(row) async for row in cursor]
        entries = []
        for row in rows:
            match = re.search(r"参考价([0-9.]+)元", str(row.get("last_reason") or ""))
            price = float(match.group(1)) if match else 0.0
            if price <= ceiling:
                continue
            entries.append(
                f"{row['ticker']}(实测{price:.2f}元，被拒{int(row.get('rejection_count') or 0)}次)"
            )
            if len(entries) >= limit:
                break
        if not entries:
            return ""
        return (
            "【近期整手不可行标的（统一行情服务实测价，非模型记忆）】\n"
            f"- 当前一手可执行上限约{ceiling:.2f}元；以下代码近{days}天实测价高于该上限，"
            "提出后会在投委会前被整手硬门直接剔除，整轮无产出：\n- "
            + "、".join(entries)
            + "\n- 不得再提出上述代码；同一逻辑请改选资料中有标的级事实、价格不超过上限的个股或ETF。"
        )

    async def format_redeployment_learning_context(self, limit: int = 5) -> str:
        """Build a local-only feedback block for research and committee agents."""
        performance = await self.get_performance_metrics()
        performance_return = performance.get("net_total_return")
        return_text = (
            "N/A"
            if performance_return is None
            else f"{float(performance_return):+.2%}"
        )
        performance_lines = [
            "【模拟账户唯一绩效与系统健康】",
            (
                f"- 唯一绩效=实时模拟账户净值收益{return_text}；"
                f"累计成交={int(performance.get('trade_count') or 0)}；"
                f"最近成交={performance.get('latest_trade_at') or '无'}；"
                f"当前投入率="
                + (
                    "N/A"
                    if performance.get("current_invested_ratio") is None
                    else f"{float(performance['current_invested_ratio']):.1%}"
                )
            ),
            "- 离线回测收益、Sharpe和leaderboard只可诊断，不能证明系统有效、不能产生best、不能放大仓位。",
        ]
        if performance.get("valuation_complete"):
            total_assets = float(performance.get("total_assets") or 0.0)
            available_cash = float(performance.get("cash") or 0.0)
            max_single_position = float(
                self.config.get("max_single_position", 0.10) or 0.10
            )
            one_lot_market_value_budget = total_assets * max_single_position
            max_executable_one_lot_quote = (
                self.cost_schedule.one_lot_execution_quote_ceiling(
                    "510300",
                    cash=available_cash,
                    total_assets=total_assets,
                    max_single_position=max_single_position,
                    lot_size=int(self.min_unit),
                )
                if self.min_unit > 0
                else 0.0
            )
            max_quote_by_cash = self.cost_schedule.max_affordable_quote(
                "510300",
                cash=available_cash,
                shares=int(self.min_unit),
            )
            if total_assets > 0 and max_executable_one_lot_quote > 0:
                performance_lines.extend([
                    (
                        f"- 当前整手可执行边界: 账户{total_assets:.2f}元，"
                        f"静态单标的上限{max_single_position:.1%}，"
                        f"每手{int(self.min_unit)}股；新建仓一手要求交易时实时价<="
                        f"{max_executable_one_lot_quote:.4f}元"
                        f"（目标市值预算{one_lot_market_value_budget:.2f}元，"
                        f"现金含最低佣金/滑点边界{max_quote_by_cash:.4f}元）。"
                    ),
                    (
                        "- 研究/投委会不得批准结构上无法买入一手的多头后再以泛化"
                        "“金额不足”结束；应换成满足同一证据门与实时整手边界的候选，"
                        "成交层仍须重新取价；不得放宽静态单标的上限。"
                    ),
                ])
                lot_memory = await self.format_lot_infeasible_memory(
                    max_executable_one_lot_quote
                )
                if lot_memory:
                    performance_lines.append(lot_memory)
        performance_lines.append("- 链路状态: " + "；".join(
            f"{key}={performance.get(key, 'unavailable')}" for key in
            ("research_status", "execution_status", "capital_status", "evaluation_status")) +
            "。现金等待不等于故障；根据具体证据定位阻塞，不为完成投入率放大获批仓位。")

        # Temporary execution blockers (closed market, daily capacity, missing
        # quote, cooldown) belong to the replay path and must not become a
        # research blacklist.  Only evidence-related vetoes are fed back to
        # proposal/voting agents.
        all_rows = [
            row
            for row in await self.get_candidate_rejection_memory(limit=max(limit * 4, limit))
            if row.get("code") in {"committee_hold", "heuristic_entry_veto"}
        ]
        rows = [row for row in all_rows if row.get("feedback_usable")][:limit]
        if not rows:
            superseded_count = sum(
                len(row.get("superseded_reason_fragments") or []) for row in all_rows
            )
            rejection_text = (
                "【模拟再配置逐标的拒绝记忆】\n"
                f"- {superseded_count}条瞬态旧理由已被当前实时估值/成交边界推翻，"
                "保留审计但不再注入提案或投票prompt；本轮必须重新形成证据。"
                if superseded_count
                else ""
            )
            return "\n\n".join(
                part for part in ("\n".join(performance_lines), rejection_text) if part
            )
        lines = [
            "【模拟再配置逐标的拒绝记忆】",
            "- 以下记录来自本地模拟账户的真实投委会/执行拒绝，不是市场事实，也不是黑名单。",
        ]
        for row in rows:
            reason = str(row.get("feedback_reason") or "未记录具体原因")[:320]
            lines.append(
                f"- {row.get('ticker')} / {row.get('code')}: "
                f"累计{int(row.get('rejection_count') or 0)}次；最近原因={reason}"
            )
        superseded_count = sum(
            len(row.get("superseded_reason_fragments") or []) for row in all_rows
        )
        if superseded_count:
            lines.append(
                f"- 已隔离{superseded_count}条过期瞬态理由（历史daily_prices缺口不得证明"
                "当前实时止损/成交不可执行）；原始数据库记录未删除。"
            )
        lines.append(
            "- 协作规则: 不得原样重提上述候选；再次提交必须指出新增的本地可追溯证据、"
            "它具体消除了哪条最近拒绝原因及失效条件，否则输出hold/空提案。"
        )
        return "\n\n".join(("\n".join(performance_lines), "\n".join(lines)))

    async def screen_proposal_lot_feasibility(
        self,
        proposals: List[Dict[str, Any]],
        *,
        round_id: str | None = None,
    ) -> tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
        """Remove structurally unbuyable long proposals before committee work.

        The quote is used only as a current screening reference: a fresh
        realtime quote, or in a closed session the validated session-boundary
        valuation reference.  Execution still creates a durable intent and
        fetches a new, fresh quote in an open market session.  Stale screening
        quotes are not rejected here because the execution path owns the
        authoritative quote gate.
        """
        assets = await self.calculate_assets()
        if (
            not assets.get("valuation_complete")
            or float(assets.get("total_assets") or 0.0) <= 0
            or int(self.min_unit or 0) <= 0
        ):
            return list(proposals or []), []

        total_assets = float(assets["total_assets"])
        cash = float(assets.get("cash") or 0.0)
        max_single_position = float(
            self.config.get("max_single_position", 0.10) or 0.10
        )
        executable_quote_ceiling = self.cost_schedule.one_lot_execution_quote_ceiling(
            "510300",
            cash=cash,
            total_assets=total_assets,
            max_single_position=max_single_position,
            lot_size=int(self.min_unit),
        )

        feasible: List[Dict[str, Any]] = []
        rejections: List[Dict[str, Any]] = []
        self.last_proposal_identity_audits = []
        identity_requests = 0
        from .market_data import MarketDataService
        for proposal in proposals or []:
            direction = str(proposal.get("direction") or "long").lower()
            ticker = self._normalize_ticker(str(proposal.get("ticker") or ""))
            if direction != "long" or not ticker:
                feasible.append(proposal)
                continue
            if not MarketDataService.is_supported_ticker(ticker):
                rejections.append({
                    "ticker": ticker,
                    "code": "proposal_ticker_unverifiable",
                    "reason": (
                        f"标的代码 {ticker} 不在 A 股/ETF 合法前缀白名单内，"
                        "无法获取真实行情。LLM 输出的 ticker 必须是 6 位 A 股或 ETF "
                        "代码（如 600xxx/000xxx/300xxx/159xxx/510xxx/588xxx 等）。"
                        "请下一轮研究有独立证据且代码可验证的标的。"
                    ),
                    "reference_price": 0.0,
                    "quote_source": "",
                    "quote_fetched_at": "",
                    "quote_purpose": "proposal_lot_feasibility_screening",
                    "max_executable_quote": executable_quote_ceiling,
                })
                continue
            order_profile = await execution_profile(getattr(self.db_service, '_connection', None), ticker, self.min_unit)
            executable_quote_ceiling = self.cost_schedule.one_lot_execution_quote_ceiling(
                order_profile, cash=cash, total_assets=total_assets, max_single_position=max_single_position,
                lot_size=order_profile.minimum_order)
            try:
                quote = await self.get_current_quote(ticker)
                quote_usable = self._quote_is_fresh(quote)
                if quote is None:
                    # Lunch break / after close: the session-boundary reference proves the ticker exists.
                    reference = await self.get_valuation_quote(ticker)
                    if reference and reference.get("valuation_only"):
                        quote = reference
                        quote_usable = True
                reference_price = (
                    float((quote or {}).get("price") or 0.0)
                    if quote_usable
                    else 0.0
                )
            except Exception as exc:
                logger.warning(
                    "Proposal lot-feasibility quote failed for %s: %s",
                    ticker,
                    exc,
                )
                reference_price = 0.0
                quote = None
                quote_usable = False
            if quote is None and reference_price <= 0:
                rejections.append({
                    "ticker": ticker,
                    "code": "proposal_ticker_unverifiable",
                    "reason": (
                        f"标的代码 {ticker} 通过白名单校验但无法从任何行情源获取报价，"
                        "疑似不存在的代码或行情源异常。拒绝进入投委会以避免"
                        "记录不可验证的决策。请下一轮研究有独立证据且代码可验证的标的。"
                    ),
                    "reference_price": 0.0,
                    "quote_source": "",
                    "quote_fetched_at": "",
                    "quote_purpose": "proposal_lot_feasibility_screening",
                    "max_executable_quote": executable_quote_ceiling,
                })
                continue
            if quote and not quote_usable:
                logger.warning(
                    "Proposal lot-feasibility quote unavailable/stale for %s; "
                    "candidate remains eligible for committee and execution must refetch",
                    ticker,
                )
            claimed_name = str(proposal.get("security_name") or "").strip()
            provider_name = str((quote or {}).get("name") or "").strip()
            fund_identity = None
            if quote_usable and claimed_name and provider_name and claimed_name != provider_name:
                from .security_identity import check_security_identity, fetch_fund_identity
                from ..domain.portfolio.instruments import is_etf_ticker
                identity = check_security_identity(ticker, claimed_name, quote)
                if (not identity["matches"] and is_etf_ticker(ticker)
                        and identity_requests < 4):
                    identity_requests += 1
                    try:
                        profile = await fetch_fund_identity(ticker)
                        identity = check_security_identity(ticker, claimed_name, quote, profile)
                        # Preserve even a successful fetch that did not match.
                        identity["profile"] = profile
                    except Exception as exc:
                        identity["lookup_error"] = type(exc).__name__
                identity.update(quote_source=quote.get("source"),
                                quote_fetched_at=quote.get("fetched_at"),
                                identity_requests_so_far=identity_requests,
                                identity_request_limit=4)
                # The captured response bytes and code/name fields are durable
                # before any changed eligibility reaches the committee. They
                # are descriptive identity evidence, never a fresh catalyst.
                if round_id:
                    from ..application.run_research_round import ResearchRoundCoordinator
                    await ResearchRoundCoordinator(self.db_service).record_event(
                        round_id, "ProposalIdentityChecked", identity)
                self.last_proposal_identity_audits.append(identity)
                if not identity["matches"]:
                    rejections.append({
                        "ticker": ticker, "code": "proposal_identity_mismatch",
                        "reason": f"提案名称{claimed_name}与行情证券名称{provider_name}不一致且未取得同代码名称依据；需核验简称/更名及资料主体，禁止自动改代码。",
                        "quote_source": str(quote.get("source") or ""),
                        "identity_check_mode": identity["mode"],
                    })
                    continue
                if round_id and (profile := identity.get("profile")):
                    tracked_index = profile["fields"].get("跟踪标的", "").strip()
                    if tracked_index and tracked_index.strip("-—") and tracked_index != "无":
                        receipt = profile["receipt"]
                        fund_identity = {
                            "ticker": ticker,
                            "fund_name": profile["fields"]["基金全称"],
                            "tracked_index": tracked_index,
                            "source_url": receipt["url"],
                            "source_sha256": receipt["sha256"],
                            "captured_at": receipt["captured_at"],
                            "publication_time": None,
                            "purpose": "security_identity_only",
                        }
            if reference_price <= 0 or reference_price <= executable_quote_ceiling:
                if reference_price > 0:
                    proposal["screening_quote"] = {
                        "price": reference_price,
                        "name": provider_name,
                        "source": str(quote.get("source") or ""),
                        "quoted_at": str(quote.get("quoted_at") or ""),
                        "fetched_at": str(quote.get("fetched_at") or ""),
                        "valuation_kind": str(quote.get("valuation_kind") or "realtime"),
                        "max_executable_quote": executable_quote_ceiling,
                        "order_rules": {"lot_size": order_profile.lot_size, "min_first_buy_size": order_profile.minimum_order,
                                        "incremental_step": order_profile.order_step},
                    }
                    snapshot = await self.get_security_snapshot(ticker)
                    if snapshot:
                        proposal["screening_quote"]["snapshot"] = snapshot
                    if fund_identity:
                        proposal["screening_quote"]["fund_identity"] = fund_identity
                feasible.append(proposal)
                continue

            rejections.append({
                "ticker": ticker,
                "code": "proposal_lot_infeasible",
                "reason": (
                    f"当前筛选参考价{reference_price:.4f}元高于整手可执行上限"
                    f"{executable_quote_ceiling:.4f}元；账户{total_assets:.2f}元、"
                    f"单标的上限{max_single_position:.1%}、最低申报{order_profile.minimum_order}股。"
                    "该报价仅用于投委会前可行性筛选，成交时仍须重新获取实时行情；"
                    "下一轮应研究有独立证据且满足整手边界的ETF/低价候选。"
                ),
                "reference_price": reference_price,
                "quote_source": str((quote or {}).get("source") or ""),
                "quote_fetched_at": str((quote or {}).get("fetched_at") or ""),
                "quote_purpose": "proposal_lot_feasibility_screening",
                "max_executable_quote": executable_quote_ceiling,
            })
        return feasible, rejections

    async def _record_candidate_rejections(
        self,
        rejections: List[Dict[str, Any]],
        *,
        source: str,
    ) -> None:
        """Upsert exact per-ticker rejection memory without reconstructing history."""
        if not self.db_service or self.db_service._connection is None:
            return
        async with self.db_service.transaction(immediate=True) as conn:
            now = datetime.now().isoformat()
            from .market_data import MarketDataService

            for item in rejections:
                ticker = self._normalize_ticker(str(item.get("ticker") or ""))
                if not MarketDataService.is_supported_ticker(ticker):
                    continue
                code = str(item.get("code") or "unknown_rejection").strip()
                reason = str(item.get("reason") or "")[:2000]
                await conn.execute(
                    """
                    INSERT INTO simulation_candidate_rejections (
                        ticker, code, rejection_count, last_reason, source,
                        first_seen_at, last_seen_at
                    ) VALUES (?, ?, 1, ?, ?, ?, ?)
                    ON CONFLICT(ticker, code) DO UPDATE SET
                        rejection_count = simulation_candidate_rejections.rejection_count + 1,
                        last_reason = excluded.last_reason,
                        source = excluded.source,
                        last_seen_at = excluded.last_seen_at
                    """,
                    (ticker, code, reason, source, now, now),
                )

    async def record_committee_outcomes(
        self,
        decisions: List[Dict[str, Any]],
        *,
        source: str = "run_discussion",
        round_id: str | None = None,
        append_round_events: bool = False,
    ) -> None:
        """Persist each committee outcome once, optionally with its round event."""
        if not self.db_service or self.db_service._connection is None:
            return
        now = datetime.now().isoformat()
        async with self.db_service.transaction(immediate=True) as conn:
            for decision in decisions:
                vote_summary = decision.get("vote_summary") or {}
                effective_round_id = round_id or decision.get("round_id")
                cursor = await conn.execute(
                    """
                    INSERT OR IGNORE INTO simulation_committee_outcomes (
                        ticker, direction, confidence, target_position,
                        vote_summary, vote_margin, vote_count, parsed_vote_count,
                        invalid_vote_count, quorum_required, quorum_met,
                        review_depth, prediction_id, evidence_gaps, reconsider_if,
                        individual_votes, stage_execution_audit, deadlock_review,
                        initial_committee_decision, source, created_at, round_id,
                        decision_id, meeting_id, outcome_code
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        self._normalize_ticker(str(decision.get("ticker") or "")),
                        str(decision.get("direction") or "hold").lower(),
                        float(decision.get("confidence") or 0.0),
                        float(decision.get("target_position") or 0.0),
                        json.dumps(vote_summary, ensure_ascii=False, sort_keys=True),
                        float(decision.get("vote_margin") or 0.0),
                        int(decision.get("vote_count") or 0),
                        int(decision.get("parsed_vote_count") or 0),
                        int(decision.get("invalid_vote_count") or 0),
                        int(decision.get("vote_quorum_required") or 0),
                        1 if decision.get("vote_quorum_met") else 0,
                        str(decision.get("review_depth") or ""),
                        str(decision.get("prediction_id") or "") or None,
                        json.dumps(
                            decision.get("evidence_gaps") or [],
                            ensure_ascii=False,
                        ),
                        json.dumps(
                            decision.get("reconsider_if") or [],
                            ensure_ascii=False,
                        ),
                        json.dumps(
                            decision.get("individual_votes") or [],
                            ensure_ascii=False,
                        ),
                        json.dumps(
                            decision.get("stage_execution_audit") or [],
                            ensure_ascii=False,
                        ),
                        json.dumps(
                            decision.get("deadlock_review") or {},
                            ensure_ascii=False,
                        ),
                        json.dumps(
                            decision.get("initial_committee_decision") or {},
                            ensure_ascii=False,
                        ),
                        str(source or "run_discussion"),
                        now,
                        effective_round_id,
                        decision.get("decision_id"),
                        decision.get("meeting_id"),
                        str(decision.get("outcome_code") or "") or None,
                    ),
                )
                if (
                    append_round_events
                    and cursor.rowcount > 0
                    and effective_round_id
                ):
                    async with conn.execute(
                        """
                        SELECT COALESCE(MAX(sequence), 0) + 1
                        FROM round_events
                        WHERE round_id = ?
                        """,
                        (effective_round_id,),
                    ) as event_cursor:
                        sequence_row = await event_cursor.fetchone()
                    await conn.execute(
                        """
                        INSERT INTO round_events (
                            round_id, sequence, event_type,
                            payload_json, created_at
                        ) VALUES (
                            ?, ?, 'CommitteeDecisionPersisted', ?, ?
                        )
                        """,
                        (
                            effective_round_id,
                            int(sequence_row[0] if sequence_row else 1),
                            json.dumps(
                                {
                                    "decision_id": decision.get("decision_id"),
                                    "ticker": decision.get("ticker"),
                                    "direction": decision.get("direction"),
                                    "parsed_vote_count": decision.get(
                                        "parsed_vote_count"
                                    ),
                                    "quorum_met": bool(
                                        decision.get("vote_quorum_met")
                                    ),
                                },
                                ensure_ascii=False,
                                sort_keys=True,
                            ),
                            now,
                        ),
                    )

    async def _write_redeployment_state(
        self,
        *,
        status: str,
        deployment_gap: float | None,
        blocker_code: str,
        blocker_reason: str,
        next_action: str,
        source: str,
        increment_attempt: bool = False,
        candidate_count: int = 0,
        trade_count: int = 0,
        entry_trade_count: int = 0,
        exit_trade_count: int = 0,
        rejection_counts: Dict[str, int] | None = None,
    ) -> None:
        if not self.db_service:
            return
        async with self.db_service.transaction(immediate=True) as conn:
            now = datetime.now().isoformat()
            completed_at = now if status == "completed" else None
            normalized_rejections = {
                str(code): int(count)
                for code, count in (rejection_counts or {}).items()
                if str(code).strip() and int(count) > 0
            }
            cumulative_rejections: Dict[str, int] = {}
            try:
                async with conn.execute(
                    "SELECT rejection_counts_total FROM simulation_redeployment_state WHERE id = 1"
                ) as cursor:
                    existing_row = await cursor.fetchone()
                if existing_row and existing_row[0]:
                    cumulative_rejections = {
                        str(code): int(count)
                        for code, count in json.loads(existing_row[0]).items()
                    }
            except (TypeError, ValueError, json.JSONDecodeError):
                cumulative_rejections = {}
            if increment_attempt:
                for code, count in normalized_rejections.items():
                    cumulative_rejections[code] = cumulative_rejections.get(code, 0) + count
            last_rejections_json = json.dumps(normalized_rejections, ensure_ascii=False, sort_keys=True)
            cumulative_rejections_json = json.dumps(cumulative_rejections, ensure_ascii=False, sort_keys=True)
            await conn.execute(
                """
                INSERT INTO simulation_redeployment_state (
                    id, status, deployment_gap, blocker_code, blocker_reason,
                    next_action, source, attempt_count, last_attempt_at,
                    last_candidate_count, last_trade_count,
                    last_entry_trade_count, last_exit_trade_count,
                    last_rejection_counts, rejection_counts_total, created_at,
                    updated_at, completed_at
                ) VALUES (1, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(id) DO UPDATE SET
                    status = excluded.status,
                    deployment_gap = excluded.deployment_gap,
                    blocker_code = excluded.blocker_code,
                    blocker_reason = excluded.blocker_reason,
                    next_action = excluded.next_action,
                    source = excluded.source,
                    attempt_count = simulation_redeployment_state.attempt_count + ?,
                    last_attempt_at = CASE WHEN ? THEN excluded.last_attempt_at ELSE simulation_redeployment_state.last_attempt_at END,
                    last_candidate_count = CASE WHEN ? THEN excluded.last_candidate_count ELSE simulation_redeployment_state.last_candidate_count END,
                    last_trade_count = CASE WHEN ? THEN excluded.last_trade_count ELSE simulation_redeployment_state.last_trade_count END,
                    last_entry_trade_count = CASE WHEN ? THEN excluded.last_entry_trade_count ELSE simulation_redeployment_state.last_entry_trade_count END,
                    last_exit_trade_count = CASE WHEN ? THEN excluded.last_exit_trade_count ELSE simulation_redeployment_state.last_exit_trade_count END,
                    last_rejection_counts = CASE WHEN ? THEN excluded.last_rejection_counts ELSE simulation_redeployment_state.last_rejection_counts END,
                    rejection_counts_total = excluded.rejection_counts_total,
                    updated_at = excluded.updated_at,
                    completed_at = excluded.completed_at
                """,
                (
                    status, deployment_gap, blocker_code, blocker_reason, next_action,
                    source, 1 if increment_attempt else 0,
                    now if increment_attempt else None, candidate_count, trade_count,
                    entry_trade_count, exit_trade_count,
                    last_rejections_json, cumulative_rejections_json,
                    now, now, completed_at,
                    1 if increment_attempt else 0,
                    1 if increment_attempt else 0,
                    1 if increment_attempt else 0,
                    1 if increment_attempt else 0,
                    1 if increment_attempt else 0,
                    1 if increment_attempt else 0,
                    1 if increment_attempt else 0,
                ),
            )

    async def mark_redeployment_required(self, proceeds: float, source: str) -> None:
        """Put released simulated-sale cash into the durable redeployment queue."""
        if proceeds <= 0:
            return
        await self._write_redeployment_state(
            status="pending_approved_candidates",
            deployment_gap=self.cash if not self.positions else None,
            blocker_code="released_capital_pending_redeployment",
            blocker_reason=f"模拟卖出释放 {proceeds:.2f} 元，等待同一投资闭环再配置",
            next_action="投委会提供合格标的后，以实时行情重新估值并模拟成交",
            source=source,
        )

    async def record_redeployment_attempt(
        self,
        assets: Dict[str, Any],
        *,
        candidate_count: int,
        trade_count: int,
        entry_trade_count: int | None = None,
        exit_trade_count: int = 0,
        pending_count: int = 0,
        blockers: List[str] | None = None,
        rejections: List[Dict[str, Any]] | None = None,
        source: str = "run_discussion",
    ) -> Dict[str, Any]:
        """Persist one committee redeployment attempt and its exact blocker."""
        total_trade_count = max(0, int(trade_count or 0))
        entry_count = (
            total_trade_count
            if entry_trade_count is None
            else max(0, int(entry_trade_count or 0))
        )
        exit_count = max(0, int(exit_trade_count or 0))
        if entry_count + exit_count > total_trade_count:
            total_trade_count = entry_count + exit_count
        blockers = [str(item) for item in (blockers or []) if str(item).strip()]
        rejection_counts: Dict[str, int] = {}
        for item in rejections or []:
            code = str(item.get("code") or "unknown_rejection").strip()
            rejection_counts[code] = rejection_counts.get(code, 0) + 1
        await self._record_candidate_rejections(rejections or [], source=source)
        rejection_summary = ", ".join(
            f"{code}={count}" for code, count in sorted(rejection_counts.items())
        )
        if not assets.get("valuation_complete"):
            status = "blocked_valuation_incomplete"
            gap = None
            blocker_code = "realtime_valuation_incomplete"
            blocker_reason = "组合实时估值不完整；" + "；".join(blockers)
            next_action = "补齐所有持仓实时行情后重试；禁止用旧价或成本价兜底"
        else:
            gap = float(assets.get("deployment_gap") or 0.0)
            if gap <= 0.01:
                status = "completed"
                blocker_code = ""
                blocker_reason = f"资金部署达到配置目标{self.target_invested_ratio:.0%}"
                next_action = "继续逐仓生命周期复核"
            elif entry_count > 0:
                status = "partially_redeployed"
                blocker_code = "residual_operational_cash"
                direction_summary = f"本轮买入成交{entry_count}笔"
                if exit_count:
                    direction_summary += f"、退出成交{exit_count}笔"
                blocker_reason = (
                    f"已完成部分再配置（{direction_summary}）；"
                    + ("；".join(blockers) or "余款受整手/手续费约束")
                )
                next_action = "下一轮继续消费剩余部署缺口"
            elif pending_count > 0:
                status = "pending_market_session"
                blocker_code = "market_session_pending"
                blocker_reason = (
                    f"{pending_count}条裁决等待下一交易时段；"
                    + ("；".join(blockers) or "成交前重新取实时行情并重过全部风控")
                )
                next_action = "下一交易时段先回放退出，再按实时行情、组合估值和每日5笔硬门回放买入"
            elif candidate_count <= 0:
                status = "blocked_no_approved_candidates"
                blocker_code = "missing_approved_candidates"
                release_reason = (
                    f"本轮仅有{exit_count}笔退出成交，释放现金尚未完成买入再配置；"
                    if exit_count
                    else ""
                )
                blocker_reason = (
                    release_reason
                    + "投委会没有批准可执行的多头候选；"
                    + "；".join(blockers)
                )
                next_action = (
                    f"下一轮优先处理拒绝码: {rejection_summary}；补齐对应证据或输入后再提交候选"
                    if rejection_summary
                    else "下一轮投委会必须给出合格候选或逐项记录证据否决原因"
                )
            else:
                status = "blocked_candidate_execution"
                blocker_code = "candidate_execution_blocked"
                release_reason = (
                    f"本轮{exit_count}笔退出成交仅释放现金、没有完成再配置；"
                    if exit_count
                    else ""
                )
                blocker_reason = (
                    release_reason
                    + "候选未能成交；"
                    + ("；".join(blockers) or "未返回可执行成交")
                )
                next_action = "按记录的实时行情/证据/整手阻塞逐项重试"
        await self._write_redeployment_state(
            status=status,
            deployment_gap=gap,
            blocker_code=blocker_code,
            blocker_reason=blocker_reason,
            next_action=next_action,
            source=source,
            increment_attempt=True,
            candidate_count=candidate_count,
            trade_count=total_trade_count,
            entry_trade_count=entry_count,
            exit_trade_count=exit_count,
            rejection_counts=rejection_counts,
        )
        return await self.get_redeployment_state()

    async def count_trades_on_date(self, day: datetime | None = None) -> int:
        """Count persisted simulated fills so the daily cap survives restarts."""
        if not self.db_service:
            return 0
        target = (day or datetime.now()).date().isoformat()
        try:
            async with self.db_service._connection.execute(
                "SELECT COUNT(*) FROM simulation_trades WHERE date(traded_at) = ?",
                (target,),
            ) as cursor:
                row = await cursor.fetchone()
            return int(row[0] if row else 0)
        except Exception:
            return 0

    async def record_pending_decision(
        self,
        *,
        ticker: str,
        direction: str,
        target_position: float,
        reason: str,
        defer_code: str,
        confidence: float | None = None,
        source: str = "investment_simulation",
        existing_id: int | None = None,
        round_id: str | None = None,
        intent_id: str | None = None,
    ) -> int | None:
        """Persist an unfilled ruling without trusting or storing a proposed price.

        Pending decisions are evidence for the next trading session, not orders.
        Any later executor must pass the normal market-hours, realtime-quote,
        valuation, risk-cap, and daily-frequency gates again.
        """
        if not self.db_service:
            return None
        conn = self.db_service._connection
        if conn is None:
            return None
        normalized_ticker = self._normalize_ticker(ticker)
        normalized_direction = str(direction or "hold").lower()
        # A sell ruling for an existing position is a durable lifecycle
        # obligation, not a time-limited entry thesis.  It must survive long
        # closures and quote outages until a fresh open-session quote can
        # execute it (or the position is independently gone).  Entry rulings
        # keep the configured expiry window so stale committee views cannot
        # turn into future buys.
        durable_exit = bool(
            intent_id and normalized_direction in {"sell", "short"}
        )
        now_dt = datetime.now()
        now = now_dt.isoformat()
        expires_at = (
            None
            if durable_exit
            else (
                now_dt + timedelta(days=self.pending_decision_max_age_days)
            ).isoformat()
        )
        try:
            async with self.db_service.transaction(immediate=True) as conn:
                if existing_id is None:
                    if intent_id:
                        lookup_sql = (
                            "SELECT id FROM simulation_pending_decisions "
                            "WHERE intent_id = ? "
                            "AND status IN ('pending_next_trading_session', 'replaying') "
                            "ORDER BY id DESC LIMIT 1"
                        )
                        lookup_params = (intent_id,)
                    else:
                        lookup_sql = (
                            "SELECT id FROM simulation_pending_decisions "
                            "WHERE ticker = ? AND direction = ? "
                            "AND status IN ('pending_next_trading_session', 'replaying') "
                            "AND intent_id IS NULL "
                            "ORDER BY id DESC LIMIT 1"
                        )
                        lookup_params = (normalized_ticker, normalized_direction)
                    async with conn.execute(lookup_sql, lookup_params) as cursor:
                        existing = await cursor.fetchone()
                    existing_id = int(existing[0]) if existing else None
                if existing_id is not None:
                    cursor = await conn.execute(
                        """
                        UPDATE simulation_pending_decisions
                        SET ticker = ?, direction = ?, target_position = ?, confidence = ?,
                            reason = ?, defer_code = ?, source = ?,
                            status = 'pending_next_trading_session', updated_at = ?,
                            expires_at = CASE WHEN ? = 1 THEN NULL
                                              ELSE COALESCE(expires_at, ?) END,
                            resolution = ?,
                            round_id = COALESCE(?, round_id),
                            intent_id = COALESCE(?, intent_id)
                        WHERE id = ?
                        """,
                        (
                            normalized_ticker,
                            normalized_direction,
                            max(0.0, min(float(target_position or 0.0), 1.0)),
                            confidence,
                            str(reason or "")[:2000],
                            str(defer_code or "execution_deferred"),
                            str(source or "investment_simulation"),
                            now,
                            int(durable_exit),
                            expires_at,
                            f"replay_deferred:{defer_code}"[:500],
                            round_id,
                            intent_id,
                            int(existing_id),
                        ),
                    )
                    return int(existing_id) if cursor.rowcount else None
                cursor = await conn.execute(
                    """
                    INSERT INTO simulation_pending_decisions (
                        ticker, direction, target_position, confidence, reason,
                        defer_code, source, status, created_at, updated_at, expires_at,
                        round_id, intent_id
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, 'pending_next_trading_session', ?, ?, ?, ?, ?)
                    """,
                    (
                        normalized_ticker,
                        normalized_direction,
                        max(0.0, min(float(target_position or 0.0), 1.0)),
                        confidence,
                        str(reason or "")[:2000],
                        str(defer_code or "execution_deferred"),
                        str(source or "investment_simulation"),
                        now,
                        now,
                        expires_at,
                        round_id,
                        intent_id,
                    ),
                )
                return int(cursor.lastrowid)
        except Exception as exc:
            logger.warning("Failed to persist pending simulated decision for %s: %s", ticker, exc)
            return None

    async def create_execution_intent(
        self,
        *,
        ticker: str,
        direction: str,
        target_position: float,
        reason: str,
        confidence: float | None = None,
        round_id: str | None = None,
        decision_id: str | None = None,
        priority: int = 100,
        idempotency_key: str | None = None,
        holding_period_days: int | None = None,
        strategy_stop_loss_pct: float | None = None,
        strategy_take_profit_pct: float | None = None,
        failure_conditions: str | None = None,
    ) -> str | None:
        """Persist a typed price-free ruling before attempting a fill."""
        if not self.db_service or self.db_service._connection is None:
            return None
        intent = ExecutionIntent(
            ticker=self._normalize_ticker(ticker),
            direction=str(direction or "hold").lower(),
            target_position=max(0.0, min(float(target_position or 0.0), 1.0)),
            confidence=confidence,
            reason=str(reason or ""),
            round_id=round_id,
            decision_id=decision_id,
            priority=int(priority),
            idempotency_key=idempotency_key,
        )
        # Explicit fractions only; the producer converts percentage points.
        # Never guess whether 1 means 1% or 100% at the persistence boundary.
        normalized_stop = None
        if strategy_stop_loss_pct is not None:
            value = float(strategy_stop_loss_pct)
            normalized_stop = value
        normalized_take = None
        if strategy_take_profit_pct is not None:
            value = float(strategy_take_profit_pct)
            normalized_take = value
        normalized_days = (
            int(holding_period_days)
            if holding_period_days is not None else None
        )
        if holding_period_days is not None and (
            isinstance(holding_period_days, bool)
            or normalized_days != float(holding_period_days)
            or not 1 <= normalized_days <= 180
        ):
            raise ValueError("holding period must be an integer from 1 to 180")
        if normalized_stop is not None and (
            not math.isfinite(normalized_stop) or not -1 < normalized_stop < 0
        ):
            raise ValueError("strategy stop must be a finite loss fraction between -1 and 0")
        if normalized_take is not None and (
            not math.isfinite(normalized_take) or normalized_take <= 0
        ):
            raise ValueError("strategy take profit must be a positive finite fraction")
        async with self.db_service.transaction(immediate=True) as conn:
            await conn.execute(
                """
                INSERT OR IGNORE INTO execution_intents (
                    id, round_id, decision_id, ticker, direction, target_position,
                    confidence, priority, reason, status, defer_code, resolution,
                    idempotency_key, created_at, updated_at, expires_at,
                    holding_period_days, strategy_stop_loss_pct,
                    strategy_take_profit_pct, failure_conditions
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, NULL, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    intent.id,
                    intent.round_id,
                    intent.decision_id,
                    intent.ticker,
                    intent.direction,
                    intent.target_position,
                    intent.confidence,
                    intent.priority,
                    intent.reason,
                    intent.status.value,
                    intent.stable_idempotency_key,
                    intent.created_at,
                    intent.updated_at,
                    intent.expires_at,
                    normalized_days,
                    normalized_stop,
                    normalized_take,
                    failure_conditions,
                ),
            )
            async with conn.execute(
                "SELECT id FROM execution_intents WHERE idempotency_key = ?",
                (intent.stable_idempotency_key,),
            ) as cursor:
                row = await cursor.fetchone()
            return str(row[0]) if row else None

    async def _set_execution_intent_status(
        self,
        intent_id: str | None,
        *,
        status: str,
        resolution: str,
        defer_code: str | None = None,
        pending_decision_id: int | None = None,
    ) -> None:
        if (
            not intent_id
            or not self.db_service
            or self.db_service._connection is None
        ):
            return
        now = datetime.now().isoformat()
        resolution_text = str(resolution or "")[:1000]
        if status == "rejected":
            async with self.db_service._connection.execute(
                "SELECT ticker, round_id FROM execution_intents WHERE id = ?",
                (intent_id,),
            ) as cursor:
                intent_row = await cursor.fetchone()
            if not intent_row:
                return
            await AtomicSimulationExecutor(
                self.db_service,
                max_daily_trades=self.max_daily_trades,
                max_quote_age_seconds=self.max_realtime_quote_age_seconds,
            ).commit_unquoted_rejection(
                UnquotedExecutionRejectionCommitRequest(
                    ticker=str(intent_row[0] or ""),
                    code=str(defer_code or "execution_rejected"),
                    reason=resolution_text,
                    intent_id=intent_id,
                    round_id=str(intent_row[1]) if intent_row[1] else None,
                    pending_decision_id=pending_decision_id,
                    deployment_gap=float(self.cash),
                )
            )
            return
        async with self.db_service.transaction(immediate=True) as conn:
            await conn.execute(
                """
                UPDATE execution_intents
                SET status = ?, resolution = ?, defer_code = ?, updated_at = ?
                WHERE id = ? AND status <> 'executed'
                """,
                (
                    status,
                    resolution_text,
                    defer_code,
                    now,
                    intent_id,
                ),
            )
            if pending_decision_id is not None and status == "rejected":
                await conn.execute(
                    """
                    UPDATE simulation_pending_decisions
                    SET status = 'rejected', resolution = ?, defer_code = ?,
                        updated_at = ?, resolved_at = ?
                    WHERE id = ? AND status = 'replaying'
                    """,
                    (
                        resolution_text,
                        defer_code,
                        now,
                        now,
                        int(pending_decision_id),
                    ),
                )

    async def update_execution_intent(
        self,
        intent_id: str,
        *,
        target_position: float,
        reason: str,
    ) -> bool:
        """Refine a price-free ruling after sizing, before execution."""
        if not self.db_service or self.db_service._connection is None:
            return False
        async with self.db_service.transaction(immediate=True) as conn:
            cursor = await conn.execute(
                """
                UPDATE execution_intents
                SET target_position = ?, reason = ?, updated_at = ?
                WHERE id = ? AND status = 'pending'
                """,
                (
                    max(0.0, min(float(target_position or 0.0), 1.0)),
                    str(reason or "")[:2000],
                    datetime.now().isoformat(),
                    intent_id,
                ),
            )
            return bool(cursor.rowcount)

    async def reject_execution_intent(
        self,
        intent_id: str | None,
        *,
        code: str,
        reason: str,
    ) -> None:
        """Persist an auditable non-fill after a ruling reaches execution."""
        await self._set_execution_intent_status(
            intent_id,
            status="rejected",
            resolution=reason,
            defer_code=code,
        )

    async def execute_intent(
        self,
        intent_id: str,
        llm: LLMClient = None,
        *,
        pending_decision_id: int | None = None,
        signal_count: int | None = None,
        risk_cap_already_applied: bool = True,
    ) -> Dict[str, Any]:
        """Canonical simulated-execution entry; callers cannot provide a price."""
        if not self.db_service or self.db_service._connection is None:
            return {
                "success": False,
                "action": "error",
                "reason": "模拟执行数据库不可用",
            }
        async with self.db_service._connection.execute(
            "SELECT * FROM execution_intents WHERE id = ?",
            (intent_id,),
        ) as cursor:
            row = await cursor.fetchone()
        if not row:
            return {
                "success": False,
                "action": "error",
                "reason": f"执行裁决不存在: {intent_id}",
            }
        item = dict(row)
        if item.get("direction") in {"long", "buy"} and item.get("round_id") and item.get("decision_id"):
            async with self.db_service._connection.execute(
                "SELECT target_position,confidence FROM simulation_committee_outcomes "
                "WHERE round_id=? AND decision_id=? AND ticker=? ORDER BY id DESC LIMIT 1",
                (item["round_id"], item["decision_id"], item["ticker"]),
            ) as cursor:
                approval = await cursor.fetchone()
            if approval:
                from ..domain.portfolio.execution_policy import approved_execution_target
                item["target_position"] = min(float(item["target_position"]),
                    approved_execution_target(approval[0], approval[1]))
        if item["status"] == "executed":
            return {
                "success": True,
                "action": "already_executed",
                "intent_id": intent_id,
                "reason": "执行裁决已完成，幂等重放未产生新成交",
            }
        if item["status"] in {"rejected", "expired", "cancelled"}:
            return {
                "success": False,
                "action": item["status"],
                "intent_id": intent_id,
                "reason": item.get("resolution") or item["status"],
            }
        result = await self.execute_trade(
            ticker=item["ticker"],
            direction=item["direction"],
            target_position=float(item["target_position"]),
            current_price=None,
            llm=llm,
            reason=item.get("reason") or "",
            confidence=item.get("confidence"),
            risk_cap_already_applied=risk_cap_already_applied,
            signal_count=signal_count,
            pending_decision_id=pending_decision_id,
            round_id=item.get("round_id"),
            intent_id=intent_id,
            idempotency_key=item["idempotency_key"],
            holding_period_days=item.get("holding_period_days"),
            strategy_stop_loss_pct=item.get("strategy_stop_loss_pct"),
            strategy_take_profit_pct=item.get("strategy_take_profit_pct"),
            failure_conditions=item.get("failure_conditions"),
        )
        if (
            str(item.get("direction") or "").lower() in {"sell", "short"}
            and str(result.get("blocker_code") or "")
            == "realtime_quote_unavailable"
        ):
            # A mandatory lifecycle exit is a durable ruling, not a one-shot
            # quote request.  A transient open-session quote miss must keep the
            # same price-free intent retryable; permanently rejecting it would
            # strand an already-expired holding because the position episode's
            # stable idempotency key would only ever resolve to that rejection.
            # No quote snapshot or fill is created here.  Replay still has to
            # pass market hours, quote freshness, portfolio and daily-fill gates.
            pending_id = await self.record_pending_decision(
                ticker=str(item["ticker"]),
                direction=str(item["direction"]),
                target_position=float(item["target_position"]),
                confidence=item.get("confidence"),
                reason=str(item.get("reason") or "生命周期退出等待实时行情"),
                defer_code="realtime_quote_unavailable",
                source="lifecycle_exit_quote_retry",
                existing_id=pending_decision_id,
                round_id=item.get("round_id"),
                intent_id=intent_id,
            )
            if pending_id is None:
                return {
                    "intent_id": intent_id,
                    "success": False,
                    "action": "error",
                    "blocker_code": "pending_persistence_failed",
                    "reason": "生命周期退出缺价，且待执行裁决持久化失败；intent保持可重试",
                }
            retry_reason = (
                "生命周期退出缺少新鲜实时行情，保留同一price-free intent等待重放；"
                "未创建quote snapshot或fill"
            )
            await self._set_execution_intent_status(
                intent_id,
                status="deferred",
                resolution=retry_reason,
                defer_code="realtime_quote_unavailable",
                pending_decision_id=pending_id,
            )
            result = {
                **result,
                "success": False,
                "action": "pending",
                "pending_decision_id": pending_id,
                "reason": retry_reason,
            }
        action = str(result.get("action") or "")
        if action == "pending":
            await self._set_execution_intent_status(
                intent_id,
                status="deferred",
                resolution=result.get("reason") or "execution deferred",
                defer_code=str(
                    result.get("blocker_code")
                    or _execution_defer_code(result.get("reason"))
                ),
            )
        elif action == "error":
            # Persistence failures are retryable. The atomic executor has
            # rolled back every durable fill consequence, so rejecting the
            # price-free intent here would discard a valid ruling.
            pass
        elif action not in {"buy", "sell", "already_executed"}:
            execution_quote = result.get("execution_quote") or {}
            if (
                execution_quote.get("price")
                and execution_quote.get("provider")
                and execution_quote.get("fetched_at")
            ):
                blocker_code = str(
                    result.get("blocker_code") or "execution_rejected"
                )
                try:
                    committed = await AtomicSimulationExecutor(
                        self.db_service,
                        max_daily_trades=self.max_daily_trades,
                        max_quote_age_seconds=self.max_realtime_quote_age_seconds,
                        ).commit_rejection(
                        ExecutionRejectionCommitRequest(
                            ticker=str(item["ticker"]),
                            price=float(execution_quote["price"]),
                            quote_provider=str(execution_quote["provider"]),
                            quote_fetched_at=str(execution_quote["fetched_at"]),
                            quote_quoted_at=str(execution_quote.get("quoted_at") or ""),
                            code=blocker_code,
                            reason=str(
                                result.get("reason")
                                or action
                                or "execution rejected"
                            ),
                            intent_id=intent_id,
                            idempotency_key=str(item["idempotency_key"]),
                            round_id=item.get("round_id"),
                            pending_decision_id=pending_decision_id,
                            deployment_gap=result.get("deployment_gap"),
                            next_action=str(result.get("next_action") or ""),
                        )
                    )
                except Exception as exc:
                    logger.exception(
                        "Atomic simulated execution rejection failed for %s",
                        item["ticker"],
                    )
                    return {
                        "intent_id": intent_id,
                        "success": False,
                        "action": "error",
                        "blocker_code": "execution_rejection_persistence_failed",
                        "reason": f"模拟执行拒绝事务回滚: {exc}",
                    }
                result["quote_snapshot_id"] = committed.quote_snapshot_id
                result["rejection_duplicate"] = committed.duplicate
            else:
                # Missing/stale quotes intentionally create no quote snapshot.
                try:
                    await self._set_execution_intent_status(
                        intent_id,
                        status="rejected",
                        resolution=(
                            result.get("reason") or action or "execution rejected"
                        ),
                        defer_code=str(
                            result.get("blocker_code") or "execution_rejected"
                        ),
                        pending_decision_id=pending_decision_id,
                    )
                except Exception as exc:
                    logger.exception(
                        "Atomic unquoted execution rejection failed for %s",
                        item["ticker"],
                    )
                    return {
                        "intent_id": intent_id,
                        "success": False,
                        "action": "error",
                        "blocker_code": "execution_rejection_persistence_failed",
                        "reason": f"无报价模拟执行拒绝事务回滚: {exc}",
                    }
        return {"intent_id": intent_id, **result}

    async def replay_pending_decisions(
        self, max_count: int | None = None, *, eligible_tickers: set[str] | None = None,
    ) -> Dict[str, Any]:
        """Consume deferred rulings once, only in an open trading session.

        The queue stores decisions, never orders or prices.  Every replay calls
        ``execute_trade`` again, which fetches a fresh realtime quote and applies
        the current valuation, risk, cooldown and daily-fill gates.  Exits are
        replayed before entries.  A replay that does not fill is resolved as a
        rejection instead of looping forever; a daily-limit deferral keeps the
        same row pending and never creates a duplicate.
        """
        summary: Dict[str, Any] = {
            "status": "not_available",
            "pending_before": 0,
            "attempted": 0,
            "executed": 0,
            "executed_buys": 0,
            "executed_sells": 0,
            "rejected": 0,
            "expired": 0,
            "remaining": 0,
            "results": [],
        }
        if not self.db_service or self.db_service._connection is None:
            return summary

        conn = self.db_service._connection
        market_data = self._market_data_service()
        summary["pending_before"] = await self.pending_decision_count()
        if summary["pending_before"] <= 0:
            summary["status"] = "empty"
            return summary
        if not await market_data.is_trading_day():
            summary["status"] = "waiting_trading_day"
            summary["remaining"] = summary["pending_before"]
            return summary
        if (
            self.trade_during_market_hours_only
            and hasattr(market_data, "is_market_open")
            and not await market_data.is_market_open()
        ):
            summary["status"] = "waiting_market_open"
            summary["remaining"] = summary["pending_before"]
            return summary

        now = datetime.now()
        now_text = now.isoformat()
        async with self.db_service.transaction(immediate=True) as conn:
            # A prior process may have stopped between claiming and resolving a row.
            await conn.execute(
                """
                UPDATE simulation_pending_decisions
                SET status = 'pending_next_trading_session', updated_at = ?,
                    resolution = 'recovered_interrupted_replay'
                WHERE status = 'replaying'
                  AND datetime(updated_at) < datetime(?, '-30 minutes')
                """,
                (now_text, now_text),
            )
            async with conn.execute(
                """
                SELECT id, ticker, direction, target_position, confidence, reason,
                       defer_code, created_at, updated_at, expires_at, round_id, intent_id
                FROM simulation_pending_decisions
                WHERE status = 'pending_next_trading_session'
                ORDER BY CASE WHEN direction IN ('sell', 'short') THEN 0 ELSE 1 END,
                         datetime(created_at), id
                """
            ) as cursor:
                rows = [dict(row) async for row in cursor]

            eligible: List[Dict[str, Any]] = []
            for row in rows:
                if row['defer_code'] == 'settlement_pending' and exchange_date(row['updated_at']) == datetime.now(ZoneInfo('Asia/Shanghai')).date().isoformat():
                    continue
                expiry_text = str(row.get("expires_at") or "")
                durable_exit = bool(
                    row.get("intent_id")
                    and str(row.get("direction") or "").lower()
                    in {"sell", "short"}
                )
                if durable_exit:
                    # Defensive compatibility for a database created by an older
                    # runner before the non-expiring-exit migration.  Never discard
                    # a mandatory exit merely because its old queue TTL elapsed.
                    expired = False
                else:
                    try:
                        expired = bool(
                            expiry_text
                            and datetime.fromisoformat(expiry_text) < now
                        )
                    except ValueError:
                        expired = True
                if expired:
                    await conn.execute(
                        """
                        UPDATE simulation_pending_decisions
                        SET status = 'expired', updated_at = ?, resolved_at = ?,
                            resolution = 'expired_without_open-session_replay'
                        WHERE id = ? AND status = 'pending_next_trading_session'
                        """,
                        (now_text, now_text, int(row["id"])),
                    )
                    summary["expired"] += 1
                elif eligible_tickers is None or row["ticker"] in eligible_tickers:
                    eligible.append(row)

        slots = max(0, self.max_daily_trades - await self.count_trades_on_date())
        replay_limit = min(slots, max_count if max_count is not None else self.max_daily_trades)
        for row in eligible[:replay_limit]:
            pending_id = int(row["id"])
            async with self.db_service.transaction(immediate=True) as conn:
                claimed = await conn.execute(
                    """
                    UPDATE simulation_pending_decisions
                    SET status = 'replaying', updated_at = ?, replayed_at = ?,
                        replay_count = replay_count + 1
                    WHERE id = ? AND status = 'pending_next_trading_session'
                    """,
                    (datetime.now().isoformat(), datetime.now().isoformat(), pending_id),
                )
            if not claimed.rowcount:
                continue
            summary["attempted"] += 1
            try:
                if row.get("intent_id"):
                    result = await self.execute_intent(
                        str(row["intent_id"]),
                        pending_decision_id=pending_id,
                    )
                else:
                    result = await self.execute_trade(
                        ticker=str(row["ticker"]),
                        direction=str(row["direction"]),
                        target_position=float(row["target_position"]),
                        current_price=0.0,
                        reason=f"待执行裁决重放: {row.get('reason') or row.get('defer_code') or ''}",
                        confidence=row.get("confidence"),
                        risk_cap_already_applied=False,
                        pending_decision_id=pending_id,
                        round_id=row.get("round_id"),
                    )
            except Exception as exc:
                logger.exception("Pending simulated decision replay failed: id=%s", pending_id)
                result = {"success": False, "action": "error", "reason": str(exc)}

            action = str(result.get("action") or "")
            if action in {"buy", "sell"} and result.get("success"):
                summary["executed"] += 1
                if action == "buy":
                    summary["executed_buys"] += 1
                else:
                    summary["executed_sells"] += 1
                # The fill transaction already resolved this pending row
                # together with quote, fill, ledger, cash, position, intent,
                # redeployment state, round terminal and append-only event.
                summary["results"].append({"id": pending_id, **result})
                continue
            elif action == "pending":
                # ``execute_trade`` updated this same row; do not duplicate it.
                summary["results"].append({"id": pending_id, **result})
                continue
            elif action == "error":
                # A persistence failure must leave the price-free ruling
                # retryable. The failed atomic fill/rejection transaction has
                # already rolled back every durable consequence.
                async with self.db_service.transaction(immediate=True) as conn:
                    await conn.execute(
                        """
                        UPDATE simulation_pending_decisions
                        SET status = 'pending_next_trading_session',
                            updated_at = ?, resolution = ?
                        WHERE id = ? AND status = 'replaying'
                        """,
                        (
                            datetime.now().isoformat(),
                            f"retryable_after_atomic_failure:{result.get('reason', '')}"[:500],
                            pending_id,
                        ),
                    )
                summary["results"].append({"id": pending_id, **result})
                continue
            else:
                status = "rejected"
                summary["rejected"] += 1
            resolution = f"{action or 'unknown'}:{result.get('reason', '')}"[:500]
            async with self.db_service.transaction(immediate=True) as conn:
                await conn.execute(
                    """
                    UPDATE simulation_pending_decisions
                    SET status = ?, updated_at = ?, resolved_at = ?, resolution = ?
                    WHERE id = ? AND status = 'replaying'
                    """,
                    (status, datetime.now().isoformat(), datetime.now().isoformat(), resolution, pending_id),
                )
            summary["results"].append({"id": pending_id, **result})

        summary["remaining"] = await self.pending_decision_count()
        if summary["attempted"] or summary["expired"]:
            summary["status"] = "processed"
        elif slots <= 0:
            summary["status"] = "waiting_daily_capacity"
        else:
            summary["status"] = "empty"
        return summary

    async def pending_decision_count(self) -> int:
        """Return unresolved deferred rulings for entry-point diagnostics."""
        if not self.db_service or self.db_service._connection is None:
            return 0
        try:
            async with self.db_service._connection.execute(
                "SELECT COUNT(*) FROM simulation_pending_decisions "
                "WHERE status = 'pending_next_trading_session'"
            ) as cursor:
                row = await cursor.fetchone()
            return int(row[0] if row else 0)
        except Exception:
            return 0

    async def get_current_price(self, ticker: str) -> Optional[float]:
        """获取实时行情价格；不使用AI预测或历史价格替代。"""
        return await self._market_data_service().get_current_price(ticker)

    async def get_current_quote(self, ticker: str) -> Optional[Dict[str, Any]]:
        """获取带来源和抓取时间的实时行情。"""
        market_data = self._market_data_service()
        if hasattr(market_data, "get_current_quote"):
            return await market_data.get_current_quote(ticker)
        return None  # A bare price cannot establish provider event time.

    async def get_security_snapshot(self, ticker: str) -> Optional[Dict[str, Any]]:
        market_data = self._market_data_service()
        if not hasattr(market_data, "get_security_snapshot"):
            return None
        try:
            snapshot = await asyncio.wait_for(market_data.get_security_snapshot(ticker), timeout=6)
        except Exception as exc:
            logger.info("Security snapshot unavailable for %s: %s", ticker, type(exc).__name__)
            return None
        return snapshot if (snapshot or {}).get("ticker") == self._normalize_ticker(ticker) else None

    async def get_valuation_quote(self,ticker):
        market=self._market_data_service()
        if hasattr(market,'get_valuation_quote'):
            return await market.get_valuation_quote(ticker)
        return await self.get_current_quote(ticker)

    @staticmethod
    def _normalize_ticker(ticker: str) -> str:
        return normalize_ticker(ticker)

    def _trade_cost(self, ticker: str, side: str, *, price: float, shares: int):
        return self.cost_schedule.calculate(
            InstrumentProfile.from_ticker(ticker, lot_size=self.min_unit),
            side,
            price=price,
            shares=shares,
        )

    def _max_affordable_shares(
        self,
        cash: float,
        ticker: str,
        price: float,
    ) -> int:
        if cash <= 0 or price <= 0 or self.min_unit <= 0:
            return 0
        return affordable_lot_quantity(cash, price,
            InstrumentProfile.from_ticker(ticker, lot_size=self.min_unit), self.cost_schedule)

    def _max_affordable_quote(
        self,
        cash: float,
        ticker: str,
        shares: int,
    ) -> float:
        return self.cost_schedule.max_affordable_quote(
            ticker,
            cash=cash,
            shares=shares,
        )

    @staticmethod
    def realtime_quotes_enabled() -> bool:
        """Realtime quotes are mandatory by default; opt-out means no valuation/trade."""
        value = os.environ.get("SOVEREIGN_HALL_REALTIME_QUOTES", "1").strip().lower()
        return value in {"1", "true", "yes", "on"}

    async def resolve_trade_price_detail(self, ticker: str) -> Dict[str, Any]:
        """Resolve a realtime simulated fill price; never fall back to local marks."""
        code = self._normalize_ticker(ticker)
        if self.realtime_quotes_enabled():
            market = self._market_data_service()
            if hasattr(market, 'get_execution_quote'):
                quote = await market.get_execution_quote(code)
            else:
                # Shared batches may already have been fetched after all
                # intents. Their durable time boundary is checked below and
                # again under the atomic executor's transaction.
                quote = await self.get_current_quote(code)
            if self._quote_is_fresh(quote):
                return {
                    "price": float(quote["price"]),
                    "source": str(quote.get("source") or "realtime_quote"),
                    "price_at": str(quote["fetched_at"]),
                    "quoted_at": str(quote["quoted_at"]),
                }
        return {
            "price": None,
            "source": "realtime_quote_unavailable",
            "price_at": "",
        }

    def _quote_is_fresh(self, quote: Any) -> bool:
        # Re-fetching yesterday's close does not make it a current market tick.
        return is_fresh_quote(quote, max_age_seconds=self.max_realtime_quote_age_seconds)

    async def resolve_trade_price(self, ticker: str) -> tuple[Optional[float], str]:
        """Resolve a realtime-only simulated-trade price."""
        detail = await self.resolve_trade_price_detail(ticker)
        self._last_trade_quote_detail = {
            "ticker": self._normalize_ticker(ticker),
            **detail,
        }
        source = str(detail.get("source", ""))
        price_at = str(detail.get("price_at", ""))
        label = f"{source} {price_at}".strip()
        return detail.get("price"), label

    async def execute_trade(
        self,
        ticker: str,
        direction: str,
        target_position: float,
        current_price: float | None = None,
        llm: LLMClient = None,
        reason: str = "",
        confidence: float | None = None,
        signal_count: int | None = None,
        risk_cap_already_applied: bool = False,
        pending_decision_id: int | None = None,
        round_id: str | None = None,
        intent_id: str | None = None,
        idempotency_key: str | None = None,
        holding_period_days: int | None = None,
        strategy_stop_loss_pct: float | None = None,
        strategy_take_profit_pct: float | None = None,
        failure_conditions: str | None = None,
    ) -> Dict:
        """
        执行交易（支持买入、卖出、持有）

        Args:
            ticker: 股票代码
            direction: long/short
            target_position: 目标仓位比例 (0=清仓, 0.5=半仓, 1.0=满仓)
            current_price: 当前价格
            llm: LLM客户端（用于获取价格）
            reason: 交易原因

        Returns:
            交易结果
        """
        market_data = self._market_data_service()
        direction_norm = (direction or "").lower()
        if direction_norm in {'neutral', '观望'}:
            direction_norm = 'hold'
        ticker = self._normalize_ticker(ticker)

        if self.db_service and not intent_id:
            # Preserve the legacy public entry without permitting a durable
            # trade to skip its price-free ruling and canonical status path.
            intent_id = await self.create_execution_intent(
                ticker=ticker, direction=direction_norm,
                target_position=target_position, reason=reason,
                 confidence=confidence, round_id=round_id,
                 idempotency_key=idempotency_key,
                 holding_period_days=holding_period_days,
                 strategy_stop_loss_pct=strategy_stop_loss_pct,
                 strategy_take_profit_pct=strategy_take_profit_pct,
                 failure_conditions=failure_conditions)
            if not intent_id:
                return {'success': False, 'action': 'error',
                        'reason': '模拟执行裁决持久化失败，未请求成交行情'}
            return await self.execute_intent(
                intent_id, llm, pending_decision_id=pending_decision_id,
                signal_count=signal_count,
                risk_cap_already_applied=risk_cap_already_applied)

        if not await market_data.is_trading_day():
            pending_id = await self.record_pending_decision(
                ticker=ticker,
                direction=direction_norm,
                target_position=target_position,
                confidence=confidence,
                reason=reason or "非交易日裁决",
                defer_code="non_trading_day",
                existing_id=pending_decision_id,
                round_id=round_id,
                intent_id=intent_id,
            )
            return {
                'success': False,
                'action': 'pending',
                'ticker': ticker,
                'blocker_code': 'non_trading_day',
                'pending_decision_id': pending_id,
                'reason': '当前非交易日，裁决已延至下一交易时段；届时必须重新取得实时行情'
            }
        if (
            self.trade_during_market_hours_only
            and hasattr(market_data, "is_market_open")
            and not await market_data.is_market_open()
        ):
            pending_id = await self.record_pending_decision(
                ticker=ticker,
                direction=direction_norm,
                target_position=target_position,
                confidence=confidence,
                reason=reason or "闭市裁决",
                defer_code="market_closed",
                existing_id=pending_decision_id,
                round_id=round_id,
                intent_id=intent_id,
            )
            return {
                'success': False,
                'action': 'pending',
                'ticker': ticker,
                'blocker_code': 'market_closed',
                'pending_decision_id': pending_id,
                'reason': '当前不在A股交易时段，仅记录待执行裁决；下一交易时段重新取得实时行情后再判断'
            }

        trades_today = await self.count_trades_on_date()
        if trades_today >= self.max_daily_trades:
            pending_id = await self.record_pending_decision(
                ticker=ticker,
                direction=direction_norm,
                target_position=target_position,
                confidence=confidence,
                reason=reason or "超过每日成交硬门",
                defer_code="daily_trade_limit",
                existing_id=pending_decision_id,
                round_id=round_id,
                intent_id=intent_id,
            )
            return {
                'success': False,
                'action': 'pending',
                'ticker': ticker,
                'blocker_code': 'daily_trade_limit',
                'pending_decision_id': pending_id,
                'reason': (
                    f'今日模拟成交已达硬上限 {self.max_daily_trades} 笔；'
                    '裁决已持久化到下一交易时段，不允许任何调用方绕过'
                ),
            }

        # 检查冷却期
        if self.is_in_cooldown(ticker) and direction_norm not in ("short", "sell"):
            return {
                'success': False,
                'action': 'hold',
                'ticker': ticker,
                'blocker_code': 'cooldown',
                'reason': f'冷却期内，上次交易{self.last_trade_records.get(ticker, "")[:10]}'
            }

        current_shares = self.positions.get(ticker, {}).get('shares', 0)
        if direction_norm in ("hold", "neutral", "观望"):
            return {
                'success': True,
                'action': 'hold',
                'ticker': ticker,
                'blocker_code': 'committee_hold',
                'reason': '投委会裁决为观望'
            }
        if direction_norm in ("short", "sell") and current_shares <= 0:
            return {
                'success': False,
                'action': 'hold',
                'ticker': ticker,
                'blocker_code': 'short_without_position',
                'reason': '模拟账户不支持裸做空，空仓不交易'
            }

        # 委员会/调用方给出的价格仅是意见上下文，模拟成交必须重新取得实时行情。
        price, price_source = await self.resolve_trade_price(ticker)
        if price is None or price <= 0:
            return {
                'success': False,
                'action': 'hold',
                'ticker': ticker,
                'blocker_code': 'realtime_quote_unavailable',
                'reason': '无法获取实时现价，拒绝模拟交易；不使用本地估值或历史价格兜底'
            }
        quote_detail = getattr(self, "_last_trade_quote_detail", {}) or {}
        quote_provider = str(quote_detail.get("source") or "")
        quote_fetched_at = str(quote_detail.get("price_at") or "")
        quote_quoted_at = str(quote_detail.get("quoted_at") or "")
        execution_quote = {"price": float(price), "provider": quote_provider,
                           "fetched_at": quote_fetched_at, "quoted_at": quote_quoted_at}
        if self.db_service:
            async with self.db_service._connection.execute(
                'SELECT created_at FROM execution_intents WHERE id=?', (intent_id,)
            ) as cursor:
                intent_row = await cursor.fetchone()
            if not intent_row or not retrieved_after(execution_quote, intent_row[0]):
                return {'success': False, 'action': 'hold', 'ticker': ticker,
                        'blocker_code': 'realtime_quote_unavailable',
                        'reason': '行情抓取早于持久化裁决或晚于当前时间，等待重新获取实时行情'}
        if (quote_detail.get("ticker") != ticker or quote_detail.get("price") != price
                or not self._quote_is_fresh({**execution_quote, "source": quote_provider})):
            return {"success": False, "action": "hold", "ticker": ticker,
                    "blocker_code": "realtime_quote_unavailable",
                    "reason": "无法验证行情源时间，拒绝模拟交易"}

        # 计算当前持仓
        if direction_norm in ("short", "sell"):
            target_position = 0.0

        position_values, total_assets, missing_price_tickers = await self._estimate_trade_assets(ticker, price)
        invested_value = sum(position_values.values())
        deployment_gap = (
            max(
                total_assets * self.target_invested_ratio - invested_value,
                0.0,
            )
            if total_assets > 0
            else None
        )
        if missing_price_tickers and direction_norm in {"long", "buy"}:
            return {
                'success': False,
                'action': 'hold',
                'ticker': ticker,
                'blocker_code': 'valuation_incomplete',
                'execution_quote': execution_quote,
                'deployment_gap': None,
                'next_action': (
                    '补齐所有持仓实时行情后重试；禁止用旧价、成本价或prediction价格兜底'
                ),
                'reason': (
                    '组合实时估值不完整，拒绝新增/扩大模拟仓位；缺少实时现价: '
                    + ', '.join(missing_price_tickers)
                ),
            }
        current_position_value = position_values.get(ticker, 0.0)
        current_gross_exposure = sum(position_values.values()) / total_assets if total_assets > 0 else 0.0
        current_position_pct = current_position_value / total_assets if total_assets > 0 else 0.0

        # Strategy scaling happens once upstream; current hard risk limits
        # cannot be skipped by an old intent or an "already applied" flag.
        from ..core.config import get_config
        current_policy = get_config().get("simulation", {})
        if direction_norm in {"long", "buy"}:
            if not math.isfinite(float(target_position)):
                return {"success": False, "action": "hold", "ticker": ticker,
                        "blocker_code": "invalid_target", "reason": "目标仓位不是有限数值"}
            target_position, hard_reasons = cap_target_position(
                target_position, current_position=current_position_pct,
                current_gross_exposure=current_gross_exposure,
                limits=ExecutionPolicyLimits(
                    max_single_position=float(current_policy.get("max_single_position", 1.0)),
                    max_gross=float(current_policy.get("max_gross", 1.0))))
            if target_position <= current_position_pct:
                return {"success": False, "action": "hold", "ticker": ticker,
                        "blocker_code": "current_risk_limit", "execution_quote": execution_quote,
                        "reason": "当前仓位或组合风险预算不允许新增持仓"}
            if hard_reasons:
                reason += "; 当前风险限额: " + ",".join(hard_reasons)

        if direction_norm in {"long", "buy"}:
            risk_memory = await self.refresh_simulation_risk_memory()
            observed_signal_count = (
                signal_count
                if signal_count is not None
                else (1 if self.risk_context is not None else recent_prediction_observation_count(ticker))
            )
            if self.risk_context is not None:
                from dataclasses import replace
                self.risk_context = replace(self.risk_context,
                    simulation_failures=risk_memory)
            qualified_committee_evidence = False
            if self.db_service and intent_id:
                async with self.db_service._connection.execute(
                    'SELECT c.direction,c.quorum_met FROM execution_intents i '
                    'JOIN simulation_committee_outcomes c ON c.round_id=i.round_id '
                    'AND c.decision_id=i.decision_id AND c.ticker=i.ticker '
                    'WHERE i.id=? ORDER BY c.id DESC LIMIT 1', (intent_id,)
                ) as cursor:
                    approval = await cursor.fetchone()
                qualified_committee_evidence = bool(
                    approval and approval[0] in {'long', 'buy'} and approval[1])
            capped_position, cap_reason = apply_heuristic_risk_cap(
                ticker,
                float(target_position),
                confidence,
                signal_count=observed_signal_count,
                current_position=current_position_pct,
                current_gross_exposure=current_gross_exposure,
                # Persisting an order does not produce research evidence.
                # Direct callers and their deferred retries keep the same
                # conservative policy unless an actual approval is linked.
                fresh_local_evidence=qualified_committee_evidence,
                context=self.risk_context,
            )
            if cap_reason:
                reason = f"{reason}; {cap_reason}" if reason else cap_reason
            target_position = capped_position

        target_value = total_assets * target_position
        diff_value = target_value - current_position_value
        conn = getattr(self.db_service, '_connection', None)
        profile = await execution_profile(conn, ticker, self.min_unit)
        session = exchange_date(quote_fetched_at)

        # === 买入 ===
        if diff_value > 0:
            # 需要买入
            buy_amount = diff_value
            # Target position describes market value; commission is paid from
            # operational cash. Dividing the target by (1 + fee) before lot
            # rounding turned an exact one-lot 10% allocation into zero shares.
            shares_to_buy = profile.order_quantity(int((buy_amount + 1e-9) / price))

            if shares_to_buy <= 0:
                one_lot_value = float(price) * profile.minimum_order
                max_executable_quote = buy_amount / profile.minimum_order
                return {
                    'success': True,
                    'action': 'hold',
                    'ticker': ticker,
                    'blocker_code': 'lot_size_cap_infeasible',
                    'execution_quote': execution_quote,
                    'deployment_gap': deployment_gap,
                    'one_lot_value': one_lot_value,
                    'max_target_value': buy_amount,
                    'max_executable_quote': max_executable_quote,
                    'next_action': (
                        f'下一轮优先研究在当前目标仓位下实时价格不高于'
                        f'{max_executable_quote:.4f}元、且证据与投委会门槛均合格的候选；'
                        '不得放宽静态单标的上限或使用旧价'
                    ),
                    'reason': (
                        f'整手与静态仓位上限冲突：实时价{price:.4f}元，'
                        f'一手市值{one_lot_value:.2f}元，'
                        f'目标可用市值{buy_amount:.2f}元，'
                        f'可执行一手的最高实时价{max_executable_quote:.4f}元'
                    ),
                }

            cost = shares_to_buy * price
            trade_cost = self._trade_cost(
                ticker,
                "buy",
                price=price,
                shares=shares_to_buy,
            )
            commission = trade_cost.commission
            slippage_cost = trade_cost.slippage
            total_fee = trade_cost.total
            total_cost = cost + total_fee

            if total_cost > self.cash:
                # 资金不足，调整数量
                max_shares = affordable_lot_quantity(self.cash, price, profile, self.cost_schedule,
                                                     value_budget=buy_amount)
                if max_shares <= 0:
                    one_lot_cost = self._trade_cost(
                        ticker,
                        "buy",
                        price=price,
                        shares=profile.minimum_order,
                    )
                    one_lot_cash_cost = one_lot_cost.notional + one_lot_cost.total
                    max_cash_quote = self._max_affordable_quote(
                        self.cash,
                        ticker,
                        profile.minimum_order,
                    )
                    return {
                        'success': True,
                        'action': 'hold',
                        'ticker': ticker,
                        'blocker_code': 'cash_lot_infeasible',
                        'execution_quote': execution_quote,
                        'deployment_gap': deployment_gap,
                        'one_lot_cash_cost': one_lot_cash_cost,
                        'max_executable_quote': max_cash_quote,
                        'next_action': (
                            f'下一轮优先研究实时价格不高于{max_cash_quote:.4f}元、'
                            '且证据与投委会门槛均合格的候选；不得省略费用或使用旧价'
                        ),
                        'reason': (
                            f'现金与整手约束冲突：实时价{price:.4f}元，'
                            f'含佣金/滑点的一手成本{one_lot_cash_cost:.2f}元，'
                            f'可用现金{self.cash:.2f}元，'
                            f'现金可执行一手的最高实时价{max_cash_quote:.4f}元'
                        ),
                    }
                shares_to_buy = max_shares
                cost = shares_to_buy * price
                trade_cost = self._trade_cost(
                    ticker,
                    "buy",
                    price=price,
                    shares=shares_to_buy,
                )
                commission = trade_cost.commission
                slippage_cost = trade_cost.slippage
                total_fee = trade_cost.total
                total_cost = cost + total_fee

            new_cash = self.cash - total_cost
            new_positions = copy.deepcopy(self.positions)
            now = datetime.now()
            if ticker in new_positions:
                old_shares = new_positions[ticker]['shares']
                old_cost = new_positions[ticker]['avg_cost'] * old_shares
                new_shares = old_shares + shares_to_buy
                new_cost = old_cost + cost
                existing = new_positions[ticker]
                existing.update({
                    'shares': new_shares,
                    'avg_cost': new_cost / new_shares,
                    'peak_price': max(float(existing.get('peak_price') or price), price),
                })
            else:
                new_positions[ticker] = {
                    'shares': shares_to_buy,
                    'avg_cost': price,
                    'opened_at': now.isoformat(),
                    'peak_price': price,
                    'last_mark_price': price,
                    'last_mark_at': quote_fetched_at,
                    'last_mark_source': quote_provider,
                    'last_reviewed_at': now.isoformat(),
                        'review_status': 'opened',
                        'review_reason': reason or '新建模拟持仓',
                        'holding_period_days': holding_period_days,
                        'strategy_stop_loss_pct': strategy_stop_loss_pct,
                        'strategy_take_profit_pct': strategy_take_profit_pct,
                        'failure_conditions': failure_conditions,
                        'contract_source': 'execution_intent' if (
                            holding_period_days is not None
                            or strategy_stop_loss_pct is not None
                            or strategy_take_profit_pct is not None
                        ) else None,
                    }

            durable_reason = (reason or f"加仓至{target_position*100:.0f}%") + (
                f"; price_source={quote_provider} {quote_fetched_at}"
            )
            stable_key = idempotency_key or (
                f"intent:{intent_id}" if intent_id else new_id("fill")
            )
            trade_id = None
            quote_snapshot_id = None
            if self.db_service:
                try:
                    committed = await AtomicSimulationExecutor(
                        self.db_service,
                        max_daily_trades=self.max_daily_trades,
                        max_quote_age_seconds=self.max_realtime_quote_age_seconds,
                    ).commit(
                        TradeCommitRequest(
                            ticker=ticker,
                            direction="buy",
                            shares=shares_to_buy,
                            price=price,
                            gross_amount=cost,
                            commission=commission,
                            stamp_duty=0.0,
                            slippage_cost=slippage_cost,
                            total_fee=total_fee,
                            reason=durable_reason,
                            quote_provider=quote_provider,
                            quote_fetched_at=quote_fetched_at,
                            quote_quoted_at=quote_quoted_at,
                            new_cash=new_cash,
                            new_positions=new_positions,
                            idempotency_key=stable_key,
                            deployment_gap_after=max(
                                (total_assets - total_fee) * self.target_invested_ratio
                                - (invested_value + cost),
                                0.0,
                            ),
                            round_id=round_id,
                            intent_id=intent_id,
                            pending_decision_id=pending_decision_id,
                            traded_at=now.isoformat(),
                            asset_type=trade_cost.instrument_type.value,
                            cost_model_version=trade_cost.model_version,
                            expected_cash=self.cash,
                            expected_shares={t: int(p["shares"]) for t, p in self.positions.items()},
                            position_marks={t: value / self.positions[t]["shares"]
                                            for t, value in position_values.items()},
                            approved_target=target_position,
                        )
                    )
                    trade_id = committed.trade_id
                    quote_snapshot_id = committed.quote_snapshot_id
                    if committed.duplicate:
                        return {
                            "success": True,
                            "action": "already_executed",
                            "ticker": ticker,
                            "trade_id": trade_id,
                            "reason": "同一执行裁决已成交，幂等重放未产生新成交",
                        }
                except DailyTradeLimitReached:
                    pending_id = await self.record_pending_decision(
                        ticker=ticker,
                        direction=direction_norm,
                        target_position=target_position,
                        confidence=confidence,
                        reason=reason or "事务内达到每日成交硬门",
                        defer_code="daily_trade_limit",
                        existing_id=pending_decision_id,
                        round_id=round_id,
                        intent_id=intent_id,
                    )
                    return {
                        "success": False,
                        "action": "pending",
                        "ticker": ticker,
                        "pending_decision_id": pending_id,
                        "reason": (
                            f"今日模拟成交已达硬上限 {self.max_daily_trades} 笔；"
                            "裁决已持久化到下一交易时段"
                        ),
                    }
                except Exception as exc:
                    logger.exception("Atomic simulated buy failed for %s", ticker)
                    return {
                        "success": False,
                        "action": "error",
                        "ticker": ticker,
                        "reason": f"模拟买入事务回滚: {exc}",
                    }

            if conn is None:
                self._session_purchases[ticker, session] = self._session_purchases.get((ticker, session), 0) + shares_to_buy
            self.cash = new_cash
            self.positions = new_positions
            self.last_trade_date = now
            self.last_trade_records[ticker] = now.isoformat()

            return {
                'success': True,
                'action': 'buy',
                'ticker': ticker,
                'shares': shares_to_buy,
                'price': price,
                'cost': total_cost,
                'remaining_cash': self.cash,
                'trade_id': trade_id,
                'quote_snapshot_id': quote_snapshot_id,
                'price_source': quote_provider,
                'quote_fetched_at': quote_fetched_at,
            }

        # === 卖出 ===
        elif diff_value < 0 and current_shares > 0:
            # 需要卖出
            sell_value = abs(diff_value)
            requested = current_shares if target_position <= 0 else int((sell_value + 1e-9) / price)
            shares_to_sell = profile.order_quantity(requested, liquidating=current_shares)
            available = (await sellable_shares(conn, profile, current_shares, session) if conn is not None
                         else current_shares - (self._session_purchases.get((ticker, session), 0)
                                                if profile.settlement == 'T+1' else 0))
            if shares_to_sell > available:
                # Each intent authorizes a single atomic fill. Keep a full-exit ruling
                # intact when the available inventory cannot satisfy it yet.
                pending_id = await self.record_pending_decision(ticker=ticker, direction=direction_norm,
                    target_position=target_position, confidence=confidence, reason=reason or '等待持仓交收',
                    defer_code='settlement_pending', existing_id=pending_decision_id,
                    round_id=round_id, intent_id=intent_id)
                return {'success': False, 'action': 'pending' if pending_id or conn is None else 'error',
                        'ticker': ticker, 'blocker_code': 'settlement_pending', 'sellable_shares': available,
                        'pending_decision_id': pending_id, 'reason': f'可卖{available}股，等待交收后重放原退出裁决'}

            if shares_to_sell <= 0:
                return {
                    'success': True,
                    'action': 'hold',
                    'ticker': ticker,
                    'blocker_code': 'sell_lot_size_no_change',
                    'execution_quote': execution_quote,
                    'deployment_gap': deployment_gap,
                    'reason': '目标减仓数量不足一手，未改变模拟持仓',
                }

            if shares_to_sell > current_shares:
                shares_to_sell = current_shares

            proceeds = shares_to_sell * price
            trade_cost = self._trade_cost(
                ticker,
                "sell",
                price=price,
                shares=shares_to_sell,
            )
            trading_fee = trade_cost.commission
            stamp_duty = trade_cost.stamp_duty
            slippage_cost = trade_cost.slippage
            total_fee = trade_cost.total
            net_proceeds = proceeds - total_fee

            new_cash = self.cash + net_proceeds
            remaining_shares = current_shares - shares_to_sell
            new_positions = copy.deepcopy(self.positions)
            if remaining_shares > 0:
                new_positions[ticker]['shares'] = remaining_shares
            else:
                del new_positions[ticker]

            now = datetime.now()
            durable_reason = (reason or f"减仓至{target_position*100:.0f}%") + (
                f"; price_source={quote_provider} {quote_fetched_at}"
            )
            stable_key = idempotency_key or (
                f"intent:{intent_id}" if intent_id else new_id("fill")
            )
            trade_id = None
            quote_snapshot_id = None
            if self.db_service:
                try:
                    committed = await AtomicSimulationExecutor(
                        self.db_service,
                        max_daily_trades=self.max_daily_trades,
                        max_quote_age_seconds=self.max_realtime_quote_age_seconds,
                    ).commit(
                        TradeCommitRequest(
                            ticker=ticker,
                            direction="sell",
                            shares=shares_to_sell,
                            price=price,
                            gross_amount=proceeds,
                            commission=trading_fee,
                            stamp_duty=stamp_duty,
                            slippage_cost=slippage_cost,
                            total_fee=total_fee,
                            reason=durable_reason,
                            quote_provider=quote_provider,
                            quote_fetched_at=quote_fetched_at,
                            quote_quoted_at=quote_quoted_at,
                            new_cash=new_cash,
                            new_positions=new_positions,
                            idempotency_key=stable_key,
                            deployment_gap_after=max(
                                (total_assets - total_fee) * self.target_invested_ratio
                                - (invested_value - proceeds),
                                0.0,
                            ),
                            round_id=round_id,
                            intent_id=intent_id,
                            pending_decision_id=pending_decision_id,
                            traded_at=now.isoformat(),
                            asset_type=trade_cost.instrument_type.value,
                            cost_model_version=trade_cost.model_version,
                            expected_cash=self.cash,
                            expected_shares={t: int(p["shares"]) for t, p in self.positions.items()},
                        )
                    )
                    trade_id = committed.trade_id
                    quote_snapshot_id = committed.quote_snapshot_id
                    if committed.duplicate:
                        return {
                            "success": True,
                            "action": "already_executed",
                            "ticker": ticker,
                            "trade_id": trade_id,
                            "reason": "同一执行裁决已成交，幂等重放未产生新成交",
                        }
                except DailyTradeLimitReached:
                    pending_id = await self.record_pending_decision(
                        ticker=ticker,
                        direction=direction_norm,
                        target_position=target_position,
                        confidence=confidence,
                        reason=reason or "事务内达到每日成交硬门",
                        defer_code="daily_trade_limit",
                        existing_id=pending_decision_id,
                        round_id=round_id,
                        intent_id=intent_id,
                    )
                    return {
                        "success": False,
                        "action": "pending",
                        "ticker": ticker,
                        "pending_decision_id": pending_id,
                        "reason": (
                            f"今日模拟成交已达硬上限 {self.max_daily_trades} 笔；"
                            "裁决已持久化到下一交易时段"
                        ),
                    }
                except Exception as exc:
                    logger.exception("Atomic simulated sell failed for %s", ticker)
                    return {
                        "success": False,
                        "action": "error",
                        "ticker": ticker,
                        "reason": f"模拟卖出事务回滚: {exc}",
                    }

            self.cash = new_cash
            self.positions = new_positions
            self.last_trade_date = now
            self.last_trade_records[ticker] = now.isoformat()
            await self.refresh_simulation_risk_memory()

            return {
                'success': True,
                'action': 'sell',
                'ticker': ticker,
                'shares': shares_to_sell,
                'price': price,
                'proceeds': net_proceeds,
                'remaining_cash': self.cash,
                'trade_id': trade_id,
                'quote_snapshot_id': quote_snapshot_id,
                'price_source': quote_provider,
                'quote_fetched_at': quote_fetched_at,
            }

        # === 持有 ===
        return {
            'success': True,
            'action': 'hold',
            'ticker': ticker,
            'blocker_code': 'no_position_change',
            'execution_quote': execution_quote,
            'deployment_gap': deployment_gap,
            'reason': '实时估值后目标仓位无需整手调整',
        }

    async def refresh_simulation_risk_memory(self) -> List[Dict]:
        """Persist recent realized-loss memory derived from local simulated trades."""
        if not self.db_service:
            return []

        try:
            conn = self.db_service._connection
            if conn is None:
                return []

            async with self.db_service.transaction(immediate=True) as conn:
                await conn.execute("""
                    CREATE TABLE IF NOT EXISTS simulation_risk_memory (
                        ticker TEXT PRIMARY KEY,
                        source TEXT NOT NULL,
                        failure_count INTEGER NOT NULL,
                        last_loss_pct REAL NOT NULL,
                        worst_loss_pct REAL NOT NULL,
                        last_trade_id INTEGER,
                        last_updated TEXT NOT NULL,
                        expires_at TEXT,
                        reason TEXT
                    )
                """)

                async with conn.execute("""
                    SELECT id, ticker, direction, shares, price, fee, reason, traded_at
                    FROM simulation_trades
                    ORDER BY datetime(traded_at), id
                """) as cursor:
                    rows = [dict(row) async for row in cursor]

                failures = derive_simulation_risk_memory(
                    rows,
                    loss_threshold=self.risk_memory_loss_threshold,
                    memory_days=self.risk_memory_days,
                )
                for failure in failures:
                    await conn.execute("""
                        INSERT INTO simulation_risk_memory (
                            ticker, source, failure_count, last_loss_pct, worst_loss_pct,
                            last_trade_id, last_updated, expires_at, reason
                        )
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                        ON CONFLICT(ticker) DO UPDATE SET
                            source = excluded.source,
                            failure_count = excluded.failure_count,
                            last_loss_pct = excluded.last_loss_pct,
                            worst_loss_pct = excluded.worst_loss_pct,
                            last_trade_id = excluded.last_trade_id,
                            last_updated = excluded.last_updated,
                            expires_at = excluded.expires_at,
                            reason = excluded.reason
                    """, (
                        failure["ticker"],
                        failure["source"],
                        failure["failure_count"],
                        failure["last_loss_pct"],
                        failure["worst_loss_pct"],
                        failure["last_trade_id"],
                        failure["last_updated"],
                        failure["expires_at"],
                        failure["reason"],
                    ))

                return failures
        except Exception as e:
            logger.warning(f"Failed to refresh simulation risk memory: {e}")
            return []

    async def review_open_positions(
        self,
        *,
        round_id: str | None = None,
        prepare_only: bool = False,
    ) -> List[Dict[str, Any]]:
        """Review holdings, optionally persisting exits for a shared later batch.

        Planning never requests an execution quote or changes cash/shares. The
        default retains the production lifecycle's immediate execution path.
        """
        if prepare_only and (not self.db_service or self.db_service._connection is None):
            raise RuntimeError("planning exits requires a durable account")
        reviews: List[Dict[str, Any]] = []
        now = datetime.now()
        for ticker in list(self.positions):
            pos = self.positions.get(ticker)
            if not pos:
                continue
            from .valuation_quotes import is_valid_valuation_quote
            mark=await self.get_valuation_quote(ticker)
            reference=bool(mark and mark.get('valuation_only') and is_valid_valuation_quote(mark))
            detail = ({'price':None,'candidate_price':mark['price'],
                       'price_at':mark['quoted_at'],'quoted_at':mark['quoted_at'],
                       'source':'verified_session_valuation'} if reference
                      else await self.resolve_trade_price_detail(ticker))
            executable_price = detail.get("price")
            diagnostic_price = executable_price or detail.get("candidate_price")
            review = review_position(
                ticker=ticker,
                avg_cost=float(pos.get("avg_cost", 0.0) or 0.0),
                opened_at=pos.get("opened_at"),
                price=float(diagnostic_price) if diagnostic_price else None,
                price_at=detail.get("price_at"),
                price_source=str(detail.get("source", "")),
                now=now,
                max_price_age_days=self.max_trade_price_age_days,
                **position_limits(pos, stop_loss_pct=self.stop_loss_pct, take_profit_pct=self.take_profit_pct,
                                  max_holding_days=self.max_holding_days),
            )
            pos["last_reviewed_at"] = now.isoformat()
            pos["review_status"] = review.action
            pos["review_reason"] = review.reason
            pos["last_mark_price"] = diagnostic_price
            pos["last_mark_at"] = str(detail.get("price_at", ""))
            pos["last_mark_source"] = str(detail.get("source", ""))
            if diagnostic_price:
                pos["peak_price"] = max(float(pos.get("peak_price") or diagnostic_price), float(diagnostic_price))

            result = review.as_dict()
            if reference and review.action!='exit':
                result.update(action='market_closed',
                    reason='休市期间按核验后的最近交易时报价复核；成交等待开市实时行情',
                    pnl_pct=(float(mark['price'])/float(pos['avg_cost'])-1) if pos.get('avg_cost') else None,
                    valuation_only=True,quoted_at=mark['quoted_at'])
                pos['review_status']=result['action'];pos['review_reason']=result['reason']
            if review.action == "exit":
                # A lifecycle exit belongs to the open-position episode, not to
                # whichever research round happened to observe the same breach.
                # Using round_id here used to create one deferred sell intent per
                # round while the market was closed.  The first replay would sell
                # the position and every duplicate would then be rejected as a
                # naked short.  ``opened_at`` changes when a ticker is genuinely
                # re-opened, so it is the durable idempotency boundary we need.
                position_episode = str(
                    pos.get("opened_at") or "legacy_open_position"
                )
                execution_reason = (
                    f"逐仓强制复核: {review.reason}; "
                    f"review_quote_source={detail.get('source')} "
                    f"{detail.get('price_at')}; 成交前必须重新获取实时行情"
                )
                if self.db_service and self.db_service._connection is not None:
                    intent_id = await self.create_execution_intent(
                        ticker=ticker,
                        direction="sell",
                        target_position=0.0,
                        confidence=1.0,
                        reason=execution_reason,
                        round_id=round_id,
                        priority=0,
                        idempotency_key=(
                            f"lifecycle:{ticker}:exit:{position_episode}"
                        ),
                    )
                    execution = (
                        ({"success": False, "action": "prepared", "intent_id": intent_id,
                          "reason": "退出裁决已持久化，等待共同执行行情"}
                         if prepare_only else await self.execute_intent(intent_id))
                        if intent_id
                        else {
                            "success": False,
                            "action": "error",
                            "reason": "生命周期退出裁决持久化失败",
                        }
                    )
                elif executable_price:
                    # Production exits use ExecutionIntent. The in-memory seam
                    # remains for pure policy unit tests only.
                    execution = await self.execute_trade(
                        ticker=ticker,
                        direction="sell",
                        target_position=0.0,
                        current_price=float(executable_price),
                        reason=execution_reason,
                        risk_cap_already_applied=True,
                    )
                else:
                    execution = {
                        "success": False,
                        "action": "pending",
                        "blocker_code": "realtime_quote_unavailable",
                        "reason": (
                            "生命周期退出已触发，但纯内存测试路径没有可持久化的ExecutionIntent；"
                            "禁止使用旧价成交"
                        ),
                    }
                result["execution"] = execution
                if not execution.get("success") and ticker in self.positions:
                    pos["review_status"] = "exit_pending_execution"
                    pos["review_reason"] = f"{review.reason}；待执行: {execution.get('reason', 'unknown')}"
                    result["action"] = "exit_pending_execution"
                    result["reason"] = pos["review_reason"]
            reviews.append(result)

        await self.save_state()
        return reviews

    async def calculate_assets(self, prices: Dict[str, float] = None) -> Dict:
        """按经过校验的行情估值，并区分实时价和休市参考价。"""
        from .market_data import collect_realtime_quote_batch

        known_total_assets = self.cash
        # Keep the argument for API compatibility, but never trust caller-supplied
        # marks for current account valuation.
        position_prices: Dict[str, float] = {}
        position_values: Dict[str, float] = {}
        quote_details: Dict[str, Dict[str, Any]] = {}
        missing_price_tickers: List[str] = []
        realtime_quotes: Dict[str, Dict[str, Any]] = {}
        if self.realtime_quotes_enabled():
            realtime_quotes = await collect_realtime_quote_batch(
                self.positions,
                self.get_valuation_quote,
            )
        for ticker, pos in self.positions.items():
            code = self._normalize_ticker(ticker)
            price = None
            quote = realtime_quotes.get(code)
            from .valuation_quotes import is_valid_valuation_quote
            if is_valid_valuation_quote(quote):
                price = float(quote["price"])
                quote_details[code] = dict(quote)
            if not price:
                missing_price_tickers.append(code)
                continue
            position_prices[code] = price
            value = float(pos['shares']) * price
            position_values[code] = value
            known_total_assets += value

        valuation_complete = not missing_price_tickers
        deployment = (
            deployment_status(self.cash, known_total_assets, self.target_invested_ratio)
            if valuation_complete
            else None
        )
        from .valuation_quotes import valuation_summary
        return {
            **valuation_summary(quote_details),
            'cash': self.cash,
            'positions_value': known_total_assets - self.cash if valuation_complete else None,
            'total_assets': known_total_assets if valuation_complete else None,
            'known_total_assets': known_total_assets,
            'positions': self.positions.copy(),
            'position_prices': position_prices,
            'position_values': position_values,
            'quote_details': quote_details,
            'valuation_complete': valuation_complete,
            'missing_price_tickers': missing_price_tickers,
            'last_trade_date': self.last_trade_date.isoformat() if self.last_trade_date else None,
            'target_invested_ratio': self.target_invested_ratio,
            'invested_ratio': deployment['invested_ratio'] if deployment else None,
            'deployment_gap': deployment['deployment_gap'] if deployment else None,
            'valuation_rule': 'live source-time quotes while open; verified latest session marks while closed; valuation marks cannot execute',
        }

    async def get_performance_metrics(
        self,
        *,
        window_start: str | None = None,
    ) -> Dict[str, Any]:
        """Return source-validated account return with its valuation basis."""
        from .simulation_performance import build_simulation_performance

        assets = await self.calculate_assets()
        if not self.db_service or self.db_service._connection is None:
            return build_simulation_performance(
                initial_capital=self.initial_capital,
                assets=assets,
                trade_count=0,
                recorded_fees=0.0,
                latest_trade_at=None,
                window_start=window_start,
                no_trade_failure_days=int(
                    self.config.get("no_trade_failure_days", 3) or 3
                ),
                minimum_healthy_invested_ratio=float(
                    self.config.get("minimum_healthy_invested_ratio", 0.80)
                    or 0.80
                ),
            )

        conn = self.db_service._connection
        async with conn.execute(
            "SELECT COUNT(*), COALESCE(SUM(fee), 0), MAX(traded_at) "
            "FROM simulation_trades"
        ) as cursor:
            trade_row = await cursor.fetchone()
        if window_start:
            async with conn.execute(
                "SELECT COUNT(*) FROM simulation_trades "
                "WHERE datetime(traded_at) > datetime(?)",
                (window_start,),
            ) as cursor:
                window_row = await cursor.fetchone()
            trades_since = int(window_row[0] if window_row else 0)
        else:
            trades_since = 0
        async with conn.execute(
            """
            SELECT s.total_assets, s.cash, s.positions_value,
                   s.snapshot_date, s.created_at
            FROM simulation_snapshots s
            JOIN (
                SELECT snapshot_date, MAX(id) AS max_id
                FROM simulation_snapshots
                GROUP BY snapshot_date
            ) latest ON latest.max_id = s.id
            ORDER BY date(s.snapshot_date), s.id
            """
        ) as cursor:
            snapshot_rows = [dict(row) async for row in cursor]
        from .simulation_performance import classify_simulation_runtime
        runtime = await classify_simulation_runtime(conn, assets, self._market_data_service(),
            max_daily_trades=self.max_daily_trades, target_ratio=self.target_invested_ratio)
        metrics = build_simulation_performance(
            initial_capital=self.initial_capital,
            assets=assets,
            trade_count=int(trade_row[0] if trade_row else 0),
            recorded_fees=float(trade_row[1] if trade_row else 0.0),
            latest_trade_at=trade_row[2] if trade_row else None,
            snapshot_rows=snapshot_rows,
            trades_since_window_start=trades_since,
            window_start=window_start,
            **runtime,
            no_trade_failure_days=int(
                self.config.get("no_trade_failure_days", 3) or 3
            ),
            minimum_healthy_invested_ratio=float(
                self.config.get("minimum_healthy_invested_ratio", 0.80)
                or 0.80
            ),
        )
        from ..application.execute_simulation_cycle import validate_balance_checkpoint
        cash_row = await (await conn.execute("SELECT value FROM system_stats WHERE key='simulation_cash'")).fetchone()
        durable_cash = float(cash_row[0]) if cash_row else self.initial_capital
        durable_positions = {str(row[0]): int(row[1]) for row in await (await conn.execute(
            "SELECT ticker,shares FROM simulation_positions WHERE shares>0")).fetchall()}
        metrics["reconciliation"] = await validate_balance_checkpoint(conn, durable_cash,
            durable_positions, create=False)
        metrics["reconciliation"]["cached_account_matches"] = (
            math.isclose(self.cash, durable_cash, abs_tol=1e-7) and
            {t: int(p["shares"]) for t, p in self.positions.items()} == durable_positions)
        return metrics

    async def daily_reflection(self, llm: LLMClient = None) -> str:
        """
        每日反思
        读取上次记录，计算当前资产，对投资决策进行反思
        """
        if not llm:
            return ""

        # A stable input watermark avoids repeating the same old reflection.
        # A seven-day window routinely becomes empty while the account still
        # carries the consequences of older exits.  Reflection must inspect
        # complete recent investment episodes rather than infer realized loss
        # from the cash balance.
        trades = await self.get_trade_history(days=365, limit=200)

        # 获取当前资产
        assets = await self.calculate_assets()
        if not assets.get("valuation_complete"):
            return (
                "实时行情不完整，跳过资产收益反思与调仓推断；缺少实时现价: "
                + ", ".join(assets.get("missing_price_tickers", []))
            )
        watermark = json.dumps({"trade_ids": [t["id"] for t in trades],
            "positions": {t: p["shares"] for t, p in assets["positions"].items()},
            "nav_bucket": round(assets["total_assets"] / max(self.initial_capital * .01, 1))},
            sort_keys=True)
        if self.db_service:
            async with self.db_service._connection.execute(
                "SELECT value FROM system_stats WHERE key='simulation_reflection_watermark'") as cursor:
                previous = await cursor.fetchone()
            if previous and previous[0] == watermark:
                return ""

        # 获取持仓详情
        positions_text = ""
        for ticker, pos in assets['positions'].items():
            positions_text += f"- {ticker}: {pos['shares']}股, 成本 {pos['avg_cost']:.2f}\n"

        # 构建反思Prompt
        reflection_prompt = f"""
你是一位专业投资顾问，请对过去的投资操作进行反思总结。

【当前资产状态】
- 现金: {assets['cash']:.2f} 元
- 持仓市值: {assets['positions_value']:.2f} 元
- 总资产: {assets['total_assets']:.2f} 元
- 初始资金: {self.initial_capital} 元
- 收益率: {((assets['total_assets'] / self.initial_capital) - 1) * 100:.2f}%

【当前持仓】
{positions_text}

【最近交易记录】
"""

        for trade in reversed(trades[:10]):
            reflection_prompt += (
                f"- #{trade['id']} {trade['traded_at']} {trade['direction']} {trade['ticker']} "
                f"{trade['shares']}股 @ {trade['price']:.4f}，费用{trade['fee']:.4f}；"
                f"原获批仓位={trade.get('approved_position')}，执行目标={trade.get('execution_position')}；"
                f"依据/退出原因={trade.get('reason') or '未留痕'}\n")

        attribution = await self.get_event_level_attribution()
        reflection_prompt += "\n【确定性全历史交易归因（不替代账户净值）】\n" + json.dumps(
            attribution, ensure_ascii=False, default=str
        ) + "\n存在未匹配卖出时，总已实现收益未知；不得将现金差额推断成策略损失。\n"

        reflection_prompt += """
请进行以下分析：
1. 当前资产变化是否由真实交易结果驱动
2. 哪个持仓或交易最需要调整
3. 策略是否有效：只写证据，不写泛泛总结
4. 下一步建议：买入/卖出/观望、仓位变化、触发条件

唯一绩效标准是本模拟账户按实时行情计算的净值收益。离线回测收益不得用于证明策略有效。
根据当前来源、获批裁决、行情、时段和实际执行分别判断链路状态。没有合格机会时可以合理观望；
低投入、无成交或账户亏损本身不能证明执行故障，不能要求为了填满仓位而增加交易。
不得伪造候选、行情、成交或历史盈亏，没有足够证据时明确未知。
"""

        try:
            response = await llm.chat(
                system="你是专业投资顾问",
                user=reflection_prompt,
                temperature=0.5,
                max_tokens=1000
            )
            # The account owner may have serviced an exit while the model was
            # thinking. Do not attach a response about an old book to new fills.
            latest_trades = await self.get_trade_history(days=365, limit=200)
            if ([t["id"] for t in latest_trades] != [t["id"] for t in trades] or
                    {t: p["shares"] for t, p in self.positions.items()} !=
                    {t: p["shares"] for t, p in assets["positions"].items()}):
                logger.info("Discarded reflection whose account inputs changed during research")
                return ""
            if response and self.db_service:
                async with self.db_service.transaction() as conn:
                    await conn.execute(
                        "INSERT OR REPLACE INTO system_stats(key,value,updated_at) VALUES "
                        "('simulation_reflection_watermark',?,?)", (watermark, datetime.now().isoformat()))
            return response
        except Exception as e:
            logger.warning(f"Failed to generate reflection: {e}")
            return f"反思生成失败: {e}"

    async def get_event_level_attribution(self, *, limit: int = 200) -> Dict[str, Any]:
        """Return deterministic FIFO realized P&L by ticker and exit reason.

        This is diagnostic only: it never rewrites the historical ledger and
        deliberately reports unmatched legacy sales separately.
        """
        if not self.db_service or self.db_service._connection is None:
            return {"trade_count": 0, "realized_pnl": None, "unmatched_sales": []}
        async with self.db_service._connection.execute(
            """SELECT id,ticker,direction,shares,price,fee,reason,traded_at
               FROM simulation_trades ORDER BY datetime(traded_at),id""",
        ) as cursor:
            rows = [dict(row) async for row in cursor]
        from collections import defaultdict, deque
        lots = defaultdict(deque)
        by_ticker = defaultdict(float)
        by_reason = defaultdict(float)
        unmatched = []
        for row in rows:
            ticker = str(row["ticker"])
            shares = int(row["shares"] or 0)
            price = float(row["price"] or 0.0)
            fee = float(row["fee"] or 0.0)
            if row["direction"] == "buy":
                lots[ticker].append([shares, price, fee])
                continue
            remaining, basis = shares, 0.0
            while remaining > 0 and lots[ticker]:
                lot_shares, lot_price, lot_fee = lots[ticker][0]
                take = min(remaining, lot_shares)
                basis += take * lot_price + lot_fee * take / lot_shares
                remaining -= take
                lot_shares -= take
                if lot_shares:
                    lots[ticker][0] = [lot_shares, lot_price, lot_fee * lot_shares / (lot_shares + take)]
                else:
                    lots[ticker].popleft()
            if remaining:
                unmatched.append({"trade_id": row["id"], "ticker": ticker, "shares": remaining})
            matched = shares - remaining
            realized = matched * price - fee * matched / shares - basis
            by_ticker[ticker] += realized
            reason = str(row["reason"] or "unknown")
            by_reason["stop_loss" if "止损" in reason else
                      "take_profit" if "止盈" in reason else
                      "max_holding" if "最大持有期" in reason else "other"] += realized
        return {
            "trade_count": len(rows),
            "realized_pnl": None if unmatched else round(sum(by_ticker.values()), 8),
            "matched_realized_pnl": round(sum(by_ticker.values()), 8),
            "by_ticker": {k: round(v, 8) for k, v in sorted(by_ticker.items(), key=lambda x: x[1])},
            "by_exit_reason": {k: round(v, 8) for k, v in sorted(by_reason.items())},
            "unmatched_sales": unmatched,
        }

    async def get_recent_reflection(self, limit: int = 3) -> str:
        """获取最近N条反思摘要"""
        if not self.db_service:
            return ""

        try:
            conn = self.db_service._connection
            async with conn.execute("""
                SELECT reflection, snapshot_date
                FROM simulation_snapshots
                WHERE reflection IS NOT NULL AND reflection != ''
                ORDER BY snapshot_date DESC, created_at DESC, id DESC
                LIMIT ?
            """, (limit,)) as cursor:
                rows = await cursor.fetchall()

            if not rows:
                return "暂无历史反思"

            result = "【历史投资反思】\n"
            for i, row in enumerate(rows, 1):
                result += f"\n{i}. ({row[1][:10]}): {row[0][:200]}...\n"
            return result
        except Exception as e:
            logger.warning(f"Failed to get recent reflection: {e}")
            return "暂无历史反思"

    async def get_trade_history(self, days: int = 30, limit: int = 50) -> List[Dict]:
        """获取交易历史"""
        if not self.db_service:
            return []

        try:
            conn = self.db_service._connection
            async with conn.execute("""
                SELECT t.id, t.ticker, t.direction, t.shares, t.price, t.fee, t.reason, t.traded_at,
                       i.target_position,
                       (SELECT o.target_position FROM simulation_committee_outcomes o
                        WHERE o.round_id=i.round_id AND o.decision_id=i.decision_id
                          AND o.ticker=t.ticker ORDER BY o.id DESC LIMIT 1)
                FROM simulation_trades t LEFT JOIN execution_intents i ON i.id=t.intent_id
                WHERE datetime(t.traded_at) >= datetime(?)
                ORDER BY t.traded_at DESC, t.id DESC
                LIMIT ?
            """, ((datetime.now() - timedelta(days=max(0, days))).isoformat(), limit)) as cursor:
                rows = await cursor.fetchall()
                return [
                    {
                        'id': row[0],
                        'ticker': row[1],
                        'direction': row[2],
                        'shares': row[3],
                        'price': row[4],
                        'fee': row[5],
                        'reason': row[6],
                        'traded_at': row[7],
                        'execution_position': row[8],
                        'approved_position': row[9],
                    }
                    for row in rows
                ]
        except Exception as e:
            logger.warning(f"Failed to get trade history: {e}")
            return []

    async def init_tables(self):
        """初始化数据库表"""
        if not self.db_service:
            return

        async with self.db_service.connection_scope() as conn:

            # 交易记录表
            await conn.execute("""
                CREATE TABLE IF NOT EXISTS simulation_trades (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    ticker TEXT NOT NULL,
                    direction TEXT NOT NULL,
                    shares INTEGER NOT NULL,
                    price REAL NOT NULL,
                    fee REAL NOT NULL,
                    reason TEXT,
                    traded_at TEXT NOT NULL
                )
            """)

            # 持仓表
            await conn.execute("""
                CREATE TABLE IF NOT EXISTS simulation_positions (
                    ticker TEXT PRIMARY KEY,
                    shares INTEGER NOT NULL,
                    avg_cost REAL NOT NULL,
                    updated_at TEXT NOT NULL,
                    opened_at TEXT,
                    peak_price REAL,
                    last_mark_price REAL,
                    last_mark_at TEXT,
                    last_mark_source TEXT,
                    last_reviewed_at TEXT,
                    review_status TEXT,
                    review_reason TEXT
                )
            """)

            async with conn.execute("PRAGMA table_info(simulation_positions)") as cursor:
                existing_position_columns = {row[1] for row in await cursor.fetchall()}
            required_position_columns = {
                "opened_at": "TEXT",
                "peak_price": "REAL",
                "last_mark_price": "REAL",
                "last_mark_at": "TEXT",
                "last_mark_source": "TEXT",
                "last_reviewed_at": "TEXT",
                "review_status": "TEXT",
                "review_reason": "TEXT",
                "holding_period_days": "INTEGER",
                "strategy_stop_loss_pct": "REAL",
                "strategy_take_profit_pct": "REAL",
                "failure_conditions": "TEXT",
                "contract_source": "TEXT",
            }
            for column, column_type in required_position_columns.items():
                if column not in existing_position_columns:
                    await conn.execute(
                        f"ALTER TABLE simulation_positions ADD COLUMN {column} {column_type}"
                    )
            async with conn.execute("PRAGMA table_info(execution_intents)") as cursor:
                existing_intent_columns = {row[1] for row in await cursor.fetchall()}
            for column, column_type in {
                "holding_period_days": "INTEGER",
                "strategy_stop_loss_pct": "REAL",
                "strategy_take_profit_pct": "REAL",
                "failure_conditions": "TEXT",
            }.items():
                if column not in existing_intent_columns:
                    await conn.execute(
                        f"ALTER TABLE execution_intents ADD COLUMN {column} {column_type}"
                    )
            await conn.execute("""
                UPDATE simulation_positions
                SET opened_at = COALESCE(
                    opened_at,
                    (SELECT MAX(t.traded_at)
                     FROM simulation_trades t
                     WHERE t.direction = 'buy'
                       AND replace(replace(t.ticker, '.SH', ''), '.SZ', '') =
                           replace(replace(simulation_positions.ticker, '.SH', ''), '.SZ', '')),
                    updated_at
                ),
                    peak_price = COALESCE(peak_price, avg_cost),
                    review_status = COALESCE(review_status, 'pending_first_review'),
                    review_reason = COALESCE(review_reason, '等待逐仓生命周期复核')
            """)

            # 资产快照表（每日）
            await conn.execute("""
                CREATE TABLE IF NOT EXISTS simulation_snapshots (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    total_assets REAL NOT NULL,
                    cash REAL NOT NULL,
                    positions_value REAL NOT NULL,
                    reflection TEXT,
                    snapshot_date TEXT NOT NULL,
                    created_at TEXT NOT NULL
                )
            """)

            await conn.execute("""
                CREATE TABLE IF NOT EXISTS simulation_risk_memory (
                    ticker TEXT PRIMARY KEY,
                    source TEXT NOT NULL,
                    failure_count INTEGER NOT NULL,
                    last_loss_pct REAL NOT NULL,
                    worst_loss_pct REAL NOT NULL,
                    last_trade_id INTEGER,
                    last_updated TEXT NOT NULL,
                    expires_at TEXT,
                    reason TEXT
                )
            """)

            await conn.execute("""
                CREATE TABLE IF NOT EXISTS simulation_redeployment_state (
                    id INTEGER PRIMARY KEY CHECK (id = 1),
                    status TEXT NOT NULL,
                    deployment_gap REAL,
                    blocker_code TEXT,
                    blocker_reason TEXT,
                    next_action TEXT,
                    source TEXT,
                    attempt_count INTEGER NOT NULL DEFAULT 0,
                    last_attempt_at TEXT,
                    last_candidate_count INTEGER NOT NULL DEFAULT 0,
                    last_trade_count INTEGER NOT NULL DEFAULT 0,
                    last_entry_trade_count INTEGER NOT NULL DEFAULT 0,
                    last_exit_trade_count INTEGER NOT NULL DEFAULT 0,
                    last_rejection_counts TEXT NOT NULL DEFAULT '{}',
                    rejection_counts_total TEXT NOT NULL DEFAULT '{}',
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    completed_at TEXT
                )
            """)

            await conn.execute("""
                CREATE TABLE IF NOT EXISTS simulation_pending_decisions (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    ticker TEXT NOT NULL,
                    direction TEXT NOT NULL,
                    target_position REAL NOT NULL,
                    confidence REAL,
                    reason TEXT,
                    defer_code TEXT NOT NULL,
                    source TEXT NOT NULL,
                    status TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    resolved_at TEXT,
                    resolution TEXT,
                    expires_at TEXT,
                    replayed_at TEXT,
                    replay_count INTEGER NOT NULL DEFAULT 0
                )
            """)

            await conn.execute("""
                CREATE TABLE IF NOT EXISTS simulation_candidate_rejections (
                    ticker TEXT NOT NULL,
                    code TEXT NOT NULL,
                    rejection_count INTEGER NOT NULL DEFAULT 0,
                    last_reason TEXT,
                    source TEXT NOT NULL,
                    first_seen_at TEXT NOT NULL,
                    last_seen_at TEXT NOT NULL,
                    PRIMARY KEY (ticker, code)
                )
            """)
            await conn.execute("""
                CREATE TABLE IF NOT EXISTS simulation_committee_outcomes (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    ticker TEXT NOT NULL,
                    direction TEXT NOT NULL,
                    confidence REAL NOT NULL,
                    target_position REAL NOT NULL,
                    vote_summary TEXT NOT NULL,
                    vote_margin REAL NOT NULL,
                    vote_count INTEGER NOT NULL,
                    parsed_vote_count INTEGER NOT NULL,
                    invalid_vote_count INTEGER NOT NULL,
                    quorum_required INTEGER NOT NULL,
                    quorum_met INTEGER NOT NULL,
                    review_depth TEXT,
                    prediction_id TEXT,
                    evidence_gaps TEXT NOT NULL DEFAULT '[]',
                    reconsider_if TEXT NOT NULL DEFAULT '[]',
                    individual_votes TEXT NOT NULL DEFAULT '[]',
                    stage_execution_audit TEXT NOT NULL DEFAULT '[]',
                    deadlock_review TEXT NOT NULL DEFAULT '{}',
                    initial_committee_decision TEXT NOT NULL DEFAULT '{}',
                    meeting_id TEXT,
                    outcome_code TEXT,
                    source TEXT NOT NULL,
                    created_at TEXT NOT NULL
                )
            """)
            await conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_simulation_candidate_rejections_count "
                "ON simulation_candidate_rejections(rejection_count DESC, last_seen_at DESC)"
            )
            await conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_simulation_committee_outcomes_created "
                "ON simulation_committee_outcomes(created_at DESC, id DESC)"
            )
            await conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_simulation_pending_status "
                "ON simulation_pending_decisions(status, created_at)"
            )

            async with conn.execute("PRAGMA table_info(simulation_committee_outcomes)") as cursor:
                committee_columns = {row[1] for row in await cursor.fetchall()}
            committee_migrations = {
                "prediction_id": "TEXT",
                "evidence_gaps": "TEXT NOT NULL DEFAULT '[]'",
                "reconsider_if": "TEXT NOT NULL DEFAULT '[]'",
                "individual_votes": "TEXT NOT NULL DEFAULT '[]'",
                "stage_execution_audit": "TEXT NOT NULL DEFAULT '[]'",
                "deadlock_review": "TEXT NOT NULL DEFAULT '{}'",
                "initial_committee_decision": "TEXT NOT NULL DEFAULT '{}'",
                "meeting_id": "TEXT",
                "outcome_code": "TEXT",
            }
            for column, definition in committee_migrations.items():
                if column not in committee_columns:
                    await conn.execute(
                        f"ALTER TABLE simulation_committee_outcomes "
                        f"ADD COLUMN {column} {definition}"
                    )

            async with conn.execute("PRAGMA table_info(simulation_pending_decisions)") as cursor:
                pending_columns = {row[1] for row in await cursor.fetchall()}
            pending_migrations = {
                "expires_at": "TEXT",
                "replayed_at": "TEXT",
                "replay_count": "INTEGER NOT NULL DEFAULT 0",
                # A fresh DatabaseService can apply architecture migrations before
                # this legacy-owned table exists.  Add lineage locally before any
                # query uses it; the second architecture pass then installs the
                # canonical guards and indexes.
                "round_id": "TEXT",
                "intent_id": "TEXT",
            }
            for column, definition in pending_migrations.items():
                if column not in pending_columns:
                    await conn.execute(
                        f"ALTER TABLE simulation_pending_decisions ADD COLUMN {column} {definition}"
                    )
            await conn.execute(
                """
                UPDATE simulation_pending_decisions
                SET expires_at = datetime(created_at, ?)
                WHERE status = 'pending_next_trading_session'
                  AND expires_at IS NULL
                  AND NOT (
                      direction IN ('sell', 'short')
                      AND intent_id IS NOT NULL
                  )
                """,
                (f"+{self.pending_decision_max_age_days} days",),
            )

            async with conn.execute("PRAGMA table_info(simulation_redeployment_state)") as cursor:
                redeployment_columns = {row[1] for row in await cursor.fetchall()}
            redeployment_migrations = {
                "last_entry_trade_count": "INTEGER NOT NULL DEFAULT 0",
                "last_exit_trade_count": "INTEGER NOT NULL DEFAULT 0",
                "last_rejection_counts": "TEXT NOT NULL DEFAULT '{}'",
                "rejection_counts_total": "TEXT NOT NULL DEFAULT '{}'",
            }
            for column, definition in redeployment_migrations.items():
                if column not in redeployment_columns:
                    await conn.execute(
                        f"ALTER TABLE simulation_redeployment_state "
                        f"ADD COLUMN {column} {definition}"
                    )

            await conn.commit()
            await apply_architecture_migrations(conn)
        await self.refresh_simulation_risk_memory()

    async def save_snapshot(
        self,
        reflection: str = "",
        *,
        round_id: str | None = None,
    ):
        """保存每日资产快照"""
        if not self.db_service:
            return

        try:
            assets = await self.calculate_assets()
            if not assets.get("valuation_complete"):
                logger.warning(
                    "Skip simulation snapshot: realtime quotes unavailable for %s",
                    ", ".join(assets.get("missing_price_tickers", [])),
                )
                return
            async with self.db_service.transaction(immediate=True) as conn:

                await conn.execute("""
                    INSERT INTO simulation_snapshots (
                        total_assets, cash, positions_value, reflection,
                        snapshot_date, created_at, round_id
                    ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """, (
                    assets['total_assets'],
                    assets['cash'],
                    assets['positions_value'],
                    reflection[:2000] if reflection else "",
                    datetime.now().date().isoformat(),
                    datetime.now().isoformat(),
                    round_id,
                ))
                logger.info(f"Saved snapshot: total={assets['total_assets']}")
        except Exception as e:
            logger.warning(f"Failed to save snapshot: {e}")


# 辅助函数：运行每日模拟
async def run_daily_simulation(llm: LLMClient, db_service, proposals: List[Dict] = None):
    """
    运行每日模拟投资

    Args:
        llm: LLM客户端
        db_service: 数据库服务
        proposals: 提案列表（可选，用于决策）
    """
    simulation = InvestmentSimulation(db_service)
    await simulation.initialize()
    await simulation.init_tables()
    from .market_data import get_market_data

    market_data = get_market_data()
    if not await market_data.is_trading_day():
        logger.info("Skip daily simulation: today is not a trading day")
        reflection = await simulation.daily_reflection(llm)
        await simulation.save_snapshot(reflection)
        return await simulation.calculate_assets(), reflection

    # 计算当前资产
    assets = await simulation.calculate_assets()

    # 如果有提案，可以执行交易
    if proposals:
        for proposal in proposals[:3]:  # 最多处理3个提案
            ticker = proposal.get('ticker')
            direction = proposal.get('direction', 'long')
            target_position = proposal.get('target_position', 0.1)

            intent_id = await simulation.create_execution_intent(
                ticker=ticker,
                direction=direction,
                target_position=target_position,
                confidence=proposal.get("confidence"),
                reason="legacy daily-simulation proposal routed through canonical intent",
                decision_id=proposal.get("decision_id"),
                idempotency_key=(
                    f"daily:{datetime.now().date().isoformat()}:"
                    f"{proposal.get('decision_id') or ticker}:{direction}"
                ),
            )
            result = (
                await simulation.execute_intent(intent_id, llm=llm)
                if intent_id
                else {
                    "success": False,
                    "action": "error",
                    "reason": "cannot persist execution intent",
                }
            )

            if result.get('success'):
                logger.info(f"Simulation trade: {result}")

    # 生成每日反思
    reflection = await simulation.daily_reflection(llm)

    # 保存快照
    await simulation.save_snapshot(reflection)

    return assets, reflection


async def show_investment_status(db_service) -> str:
    """
    显示投资状态（供 check_db.py 调用）
    """
    simulation = InvestmentSimulation(db_service)
    await simulation.initialize()

    assets = await simulation.calculate_assets()
    trades = await simulation.get_trade_history(days=30, limit=20)

    initial = simulation.initial_capital
    if not assets.get("valuation_complete"):
        missing = ", ".join(assets.get("missing_price_tickers", []))
        return (
            "\n📊 投资模拟状态\n================\n"
            f"初始资金: {simulation.initial_capital:.2f} 元\n"
            f"当前资产: N/A（缺少实时现价: {missing}）\n"
            f"现金: {assets['cash']:.2f} 元\n"
            "规则: 只接受实时现价，不使用本地估值、历史预测价或成本价兜底。\n"
        )
    total = assets['total_assets']
    profit = total - initial
    profit_pct = (profit / initial) * 100

    status = f"""
📊 投资模拟状态
================
初始资金: {initial:.2f} 元
当前资产: {total:.2f} 元
{'📈' if profit >= 0 else '📉'} 盈亏: {profit:+.2f} 元 ({profit_pct:+.2f}%)
现金: {assets['cash']:.2f} 元
持仓市值: {assets['positions_value']:.2f} 元

📦 当前持仓:
"""
    if assets['positions']:
        for ticker, pos in assets['positions'].items():
            status += f"  {ticker}: {pos['shares']}股 @ 成本 {pos['avg_cost']:.2f}\n"
    else:
        status += "  (空仓)\n"

    status += f"\n📜 最近交易 ({len(trades)}条):\n"
    for trade in trades[:10]:
        status += f"  {trade['traded_at'][:10]} {trade['direction']} {trade['ticker']} {trade['shares']}股 @ {trade['price']:.2f}\n"

    return status
