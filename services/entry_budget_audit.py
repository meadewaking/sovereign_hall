"""Describe the approved entry budget at a research quote."""

from math import isfinite
from typing import Any

from ..domain.portfolio.costs import CostSchedule
from ..domain.portfolio.execution_policy import (
    ExecutionPolicyLimits,
    affordable_lot_quantity,
    cap_target_position,
)
from ..domain.portfolio.instruments import InstrumentProfile


def approved_entry_budget_at_reference(
    decision: dict[str, Any],
    quote: dict[str, Any] | None,
    assets: dict[str, Any],
    policy: dict[str, Any],
    costs: CostSchedule,
) -> dict[str, Any]:
    """Explain a long after confidence sizing, before tighter execution gates."""
    ticker = decision["ticker"]
    approved_days = decision.get("expected_days")
    max_days = int(policy.get("max_holding_days", 30))
    result = {
        "ticker": ticker,
        "decision_id": decision.get("decision_id"),
        "approved_target": decision["approved_target_position"],
        "target_after_confidence": decision["target_position"],
        "approved_holding_days": approved_days,
        "time_exit_at_most_days": min(max_days, approved_days) if approved_days else max_days,
    }
    if not assets.get("valuation_complete") or float(assets.get("total_assets") or 0) <= 0:
        return {**result, "status": "account_valuation_unavailable"}
    if not quote or not quote.get("source") or not quote.get("quoted_at"):
        return {**result, "status": "research_reference_unavailable"}
    price = float(quote["price"])
    if not isfinite(price) or price <= 0:
        return {**result, "status": "research_reference_unavailable"}

    nav = float(assets["total_assets"])
    cash = float(assets["cash"])
    position_values = assets.get("position_values") or {}
    current_value = float(position_values.get(ticker, 0))
    cap, _ = cap_target_position(
        decision["target_position"],
        current_position=current_value / nav,
        current_gross_exposure=sum(position_values.values()) / nav,
        limits=ExecutionPolicyLimits(
            float(policy.get("max_single_position", 0.1)),
            float(policy.get("max_gross", 1.0)),
        ),
    )
    rules = quote.get('order_rules') or {}
    profile = InstrumentProfile.from_ticker(ticker, lot_size=rules.get('lot_size', policy.get('min_unit', 100)),
        min_first_buy_size=rules.get('min_first_buy_size'), incremental_step=rules.get('incremental_step'))
    budget = max(0.0, nav * cap - current_value)
    lot_cost = costs.calculate(profile, "buy", price=price, shares=profile.minimum_order)
    shares = affordable_lot_quantity(cash, price, profile, costs, value_budget=budget)
    max_cash_price = costs.max_affordable_quote(ticker, cash=cash, shares=profile.minimum_order)
    return {
        **result,
        "status": "at_least_one_lot_at_reference" if shares else "zero_lots_at_reference",
        "reference_price": price,
        "reference_source": quote["source"],
        "reference_quoted_at": quote["quoted_at"],
        "reference_fetched_at": quote.get("fetched_at"),
        "reference_kind": quote.get("valuation_kind", "realtime"),
        "nav": nav,
        "cash": cash,
        "lot_size": profile.minimum_order,
        "one_lot_market_value": lot_cost.notional,
        "one_lot_cash_debit": lot_cost.notional + lot_cost.total,
        "position_budget_before_tighter_caps": budget,
        "max_quote_before_tighter_caps": min(budget / profile.minimum_order, max_cash_price),
    }
