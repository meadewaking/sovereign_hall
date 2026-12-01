"""Isolated earnings-revision policy; a scenario is never a fair-value claim.

No caller in the production research/execution loop imports this candidate.
The source index only screens opportunities. Original report authentication,
EPS comparability and an event-time price baseline are required for a plan.
"""
from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import date, datetime
import hashlib
import json
import math
from typing import Any

from ..domain.portfolio.costs import CostSchedule
from ..domain.portfolio.quote_freshness import MARKET_ZONE, is_fresh_quote
from ..ports.broker import assert_safe_execution_mode
from .exchange_calendar import load_exchange_calendar


VERSION = 'revision_price_response_v5'


@dataclass(frozen=True)
class RevisionPolicy:
    fiscal_year: int = 2026
    minimum_revision: float = .10
    maximum_pair_days: int = 120
    maximum_report_age_days: int = 7
    budget_fraction: float = .10
    maximum_loss_fraction_nav: float = .01
    stop_loss_fraction: float = .08
    holding_calendar_days: int = 30
    minimum_net_reward_risk: float = .8


def _number(value: Any) -> float | None:
    if isinstance(value, bool):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def _day(value: Any) -> date:
    return date.fromisoformat(str(value)[:10])


def _time(value: str) -> datetime:
    result = datetime.fromisoformat(value)
    if result.tzinfo is None:
        raise ValueError('availability/cutoff must have a time zone')
    return result.astimezone(MARKET_ZONE)


def _digest(value: Any) -> str:
    return hashlib.sha256(json.dumps(value, sort_keys=True, ensure_ascii=False,
        separators=(',', ':'), allow_nan=False).encode()).hexdigest()


def screen_revision(report: dict, receipt: dict, *, cutoff: str,
                    policy: RevisionPolicy = RevisionPolicy()) -> dict:
    """Pair strictly earlier DAYS, not peers or silently rotated fiscal years.

    All rows are captured now; none are represented as historical predictions.
    PASS is an input-rule rejection. RESEARCH is an unverified positive screen.
    """
    result = dict(version=VERSION, ticker=report.get('stockCode'), action='PASS',
                  code='invalid_input', cutoff=cutoff, policy=asdict(policy),
                  original_reports_authenticated=False, return_evidence=False)
    try:
        now = _time(cutoff)
        captured = _time(receipt['captured_at'])
        if captured > now:
            raise ValueError('receipt after cutoff')
        payload = receipt['payload']
        if receipt['status'] != 200 or int(payload['currentYear']) != policy.fiscal_year:
            raise ValueError('index fiscal-year/status mismatch')
        code = report['stockCode']
        if len(code) != 6 or not code.isdigit() or not code.startswith(
                ('000','001','002','003','300','301','600','601','603','605','688')):
            raise ValueError('not a supported A-share issuer')
        if not report.get('stockName') or not report.get('orgCode') or not report.get('infoCode'):
            raise ValueError('report identity incomplete')
        published = _day(report['publishDate'])
        age = (now.date() - published).days
        if (not 0 <= age <= policy.maximum_report_age_days or published > captured.date()
                or published.year != policy.fiscal_year or now.year != policy.fiscal_year):
            raise ValueError('future or stale publication date')
        rows = payload['data']
        current = [r for r in rows if r.get('infoCode') == report['infoCode']]
        keys = ('stockCode','stockName','orgCode','publishDate',
                'predictThisYearEps','predictNextYearEps')
        if len(current) != 1 or any(current[0].get(k) != report.get(k) for k in keys):
            raise ValueError('discovery/history report disagreement')
        previous = [r for r in rows if r.get('stockCode') == code
                    and r.get('stockName') == report['stockName']
                    and r.get('orgCode') == report['orgCode']
                    and _day(r['publishDate']).year == policy.fiscal_year
                    and 0 < (published - _day(r['publishDate'])).days <= policy.maximum_pair_days]
        result.update(available_after=captured.isoformat(), publication_time_precision='day_only',
            coverage=dict(hits=payload['hits'], rows_captured=len(rows),
                          complete=int(payload['hits']) == len(rows)), new_report=report)
        if not previous:
            result['code'] = 'no_recent_same_broker_pair'
            return result
        latest_day = max(_day(r['publishDate']) for r in previous)
        latest = [r for r in previous if _day(r['publishDate']) == latest_day]
        values = {(r.get('predictThisYearEps'), r.get('predictNextYearEps')) for r in latest}
        if len(values) != 1:
            result['code'] = 'ambiguous_previous_day_forecasts'
            return result
        old = max(latest, key=lambda r: r['infoCode'])
        result['opportunity_id'] = 'revision_event_' + _digest(dict(version=VERSION,
            ticker=code, broker=report['orgCode'], fiscal_year=policy.fiscal_year,
            old_report_id=old['infoCode'], new_report_id=report['infoCode']))[:24]
        before, after, next_before, next_after = map(_number,
            (old.get('predictThisYearEps'), report.get('predictThisYearEps'),
             old.get('predictNextYearEps'), report.get('predictNextYearEps')))
        result['old_report'] = old
        if any(v is None or v <= 0 for v in (before, after, next_before, next_after)):
            result['code'] = 'nonpositive_or_missing_eps'
            return result
        revision = after / before - 1
        result.update(fiscal_year=policy.fiscal_year, eps_revision=revision,
                      next_year_eps_revision=next_after / next_before - 1,
                      pair_days=(published - latest_day).days)
        if revision + 1e-12 < policy.minimum_revision:
            result['code'] = 'revision_below_threshold'
        elif next_after < next_before:
            result['code'] = 'next_year_forecast_declines'
        else:
            result.update(action='RESEARCH', code='authenticate_primary_pair_and_response')
        return result
    except (ValueError, TypeError, KeyError, OverflowError) as exc:
        result['input_error'] = str(exc)
        return result


def compile_plan(screen: dict, evidence: dict, state: dict, *,
                 policy: RevisionPolicy = RevisionPolicy()) -> dict:
    """Compile one bounded, nonexecuting plan from a verified positive screen.

    Evidence must name both primary reports and a corporate-action-comparable
    common pre-event session. Price response and full-cost payoff remain
    scenario assumptions, not a calibrated probability or an alpha estimate.
    """
    result = dict(screen=screen, action='PASS', code='screen_not_positive',
                  executable=False, approved=False, return_evidence=False)
    if screen.get('action') != 'RESEARCH':
        return result
    result.update(action='RESEARCH', code='primary_or_price_evidence_missing')
    try:
        if screen['policy'] != asdict(policy):
            raise ValueError('screen policy drift')
        if screen['opportunity_id'] in state.get('seen_opportunity_ids', []):
            result.update(action='PASS', code='already_observed_opportunity')
            return result
        cutoff = _time(screen['cutoff'])
        if not 0 <= (cutoff.date() - _day(screen['new_report']['publishDate'])).days <= policy.maximum_report_age_days:
            raise ValueError('report outside decision window')
        refs = evidence['primary_reports']
        expected = {screen['old_report']['infoCode'], screen['new_report']['infoCode']}
        if {r['report_id'] for r in refs} != expected or len(refs) != 2:
            raise ValueError('primary pair mismatch')
        for r in refs:
            if (r['ticker'] != screen['ticker'] or r['fiscal_year'] != policy.fiscal_year
                    or len(r['sha256']) != 64 or not r['url']
                    or not r['eps_and_share_basis_verified'] or _time(r['captured_at']) > cutoff):
                raise ValueError('primary pair not authenticated/comparable at cutoff')
        result['original_reports_authenticated'] = True
        if not evidence['corporate_action_comparable'] or not evidence['verified_calendar']:
            raise ValueError('unverified event baseline/comparability')
        publication_day = _day(screen['new_report']['publishDate'])
        calendar = load_exchange_calendar(publication_day.year)
        prior_sessions = sorted(day for day, opened in calendar.sessions.items()
                                if opened == 1 and day < publication_day.isoformat())
        if not prior_sessions or _time(calendar.fetched_at) > cutoff:
            raise ValueError('verified pre-event calendar unavailable at cutoff')
        baseline = evidence['baseline']
        if (baseline['session'] != evidence['expected_pre_event_session']
                or baseline['session'] != prior_sessions[-1]
                or _day(baseline['session']) >= _day(screen['new_report']['publishDate'])
                or baseline['stock_ticker'] != screen['ticker'] or baseline['benchmark_ticker'] != '510300'
                or not baseline['source_receipt_sha256'] or _time(baseline['captured_at']) > cutoff):
            raise ValueError('baseline identity/session/availability mismatch')
        quotes = state['quotes']
        quote, benchmark = quotes[screen['ticker']], quotes['510300']
        if any(not is_fresh_quote(q, now=cutoff, max_age_seconds=120) for q in (quote, benchmark)):
            raise ValueError('current source-time quote unavailable')
        if quote['ticker'] != screen['ticker'] or quote['name'] != screen['new_report']['stockName'] or benchmark['ticker'] != '510300':
            raise ValueError('quote identity mismatch')
        if any(q.get('source') not in {'sina_realtime_quote', 'tencent_realtime_quote', 'eastmoney_realtime_quote'}
               or any(_time(q[k]) > cutoff for k in ('fetched_at', 'quoted_at'))
               for q in (quote, benchmark)):
            raise ValueError('uncontrolled or future quote')
        # STAR first buys need at least 200 shares. Do not treat 100 as a lot.
        unit = 200 if screen['ticker'].startswith('688') else 100
        assert_safe_execution_mode(state['execution_policy']['execution_mode'])
        if type(state['trades_today']) is not int or state['trades_today'] < 0:
            raise ValueError('invalid daily fill count')
        if state['trades_today'] >= min(5, int(state['execution_policy']['max_daily_trades'])):
            result.update(action='PASS', code='daily_limit')
            return result
        nav, cash, price = map(float, (state['total_assets'], state['cash'], quote['price']))
        if not all(math.isfinite(v) and v > 0 for v in (nav, cash, price)):
            raise ValueError('account valuation incomplete')
        if state.get('positions'):
            raise ValueError('initial diagnostic requires an empty private account, no implicit topup')
        budget = min(cash, nav * policy.budget_fraction,
                     nav * float(state['execution_policy']['max_single_position']))
        costs = CostSchedule.from_mapping(state['execution_policy'])
        shares = int(budget / price // unit) * unit
        while shares and price * shares + costs.calculate(screen['ticker'], 'buy', price=price, shares=shares).total > budget:
            shares -= unit
        if shares <= 0:
            result.update(action='PASS', code='lot_or_cost_blocked', budget=budget,
                          minimum_first_buy_shares=unit)
            return result
        p0, b0, b1 = map(_number, (baseline['stock_close'], baseline['benchmark_close'], benchmark['price']))
        if any(v is None or v <= 0 for v in (p0, b0, b1)):
            raise ValueError('invalid baseline/benchmark price')
        target = p0 * (1 + screen['eps_revision']) * b1 / b0
        stop = price * (1 - policy.stop_loss_fraction)
        buy_fee = costs.calculate(screen['ticker'], 'buy', price=price, shares=shares).total
        gain = (target - price) * shares - buy_fee - costs.calculate(screen['ticker'], 'sell', price=target, shares=shares).total
        loss = (price - stop) * shares + buy_fee + costs.calculate(screen['ticker'], 'sell', price=stop, shares=shares).total
        economics = dict(shares=shares, budget=budget, notional=price*shares,
            buy_fee=buy_fee, scenario_target_price=target, stop_price=stop,
            remaining_market_relative_scenario=target/price-1, net_scenario_gain=gain,
            net_scenario_loss=loss, net_scenario_reward_risk=gain/loss,
            scenario_loss_fraction_nav=loss/nav, stock_event_response=price/p0-1,
            benchmark_event_response=b1/b0-1, cost_model_version=costs.version)
        result['economics'] = economics
        if gain <= 0 or gain/loss < policy.minimum_net_reward_risk:
            result.update(action='PASS', code='priced_response_or_cost_hurdle')
        elif loss/nav > policy.maximum_loss_fraction_nav:
            result.update(action='PASS', code='scenario_loss_budget')
        else:
            contract = dict(version=VERSION, ticker=screen['ticker'],
                opportunity_id=screen['opportunity_id'],
                action='long', cutoff=screen['cutoff'], holding_calendar_days=policy.holding_calendar_days,
                economics=economics, evidence=evidence, policy=asdict(policy),
                calendar_source_identity=calendar.source_identity,
                assumptions=['same-broker forecast is informative, not consensus',
                    'constant relative earnings multiple', 'benchmark beta=1',
                    'remaining repricing within 30 calendar days'],
                invalidation=['same-broker forecast reversal', 'primary evidence correction',
                    '8% price stop or portfolio hard risk override', '30-day expiry'],
                failure_monitor='forecast/primary changes require new authenticated captures; no automatic text monitor',
                execution='nonexecuting diagnostic; any future private-account entry requires a new durable unpriced intent and post-intent fresh controlled quote',
                calibrated_probability=None)
            contract['id'] = 'revision_contract_' + _digest(contract)[:24]
            result.update(action='POLICY_PLAN', code='bounded_hypothesis_plan', contract=contract)
        return result
    except (KeyError, ValueError, TypeError, OverflowError, RuntimeError, OSError) as exc:
        result['evidence_error'] = str(exc)
        return result
