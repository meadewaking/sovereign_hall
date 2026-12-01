"""Independent decision producers over a shared, pre-discussion input."""
from __future__ import annotations

import copy
import json
import math
from datetime import datetime, time
from pathlib import Path
from zoneinfo import ZoneInfo
from typing import Protocol

from .etf_evidence_contract import digest, instant
from .review_citations import source_spans


class DecisionProducer(Protocol):
    async def decide(self, packet: dict) -> dict: ...


def capture_input(directory, round_id, proposal, sources, topic, account, policy):
    from .research_pair_store import seal
    cutoff = datetime.now().astimezone()
    docs = []
    for row in sources:
        try:
            pub = str(row['publish_time'])
            def source_time(value):
                stamp = datetime.fromisoformat(value)
                return stamp if stamp.tzinfo else stamp.replace(tzinfo=ZoneInfo('Asia/Shanghai'))
            published = source_time(pub)
            if len(pub) == 10:
                published = datetime.combine(published.date(), time.max, tzinfo=published.tzinfo)
            available = source_time(row['crawled_at'])
            if max(available, published) > cutoff:
                continue
            docs.append({**row, 'publish_time': published.isoformat(), 'available_at': available.isoformat()})
        except (ValueError, KeyError, TypeError):
            continue
    raw = dict(proposal=proposal, documents=docs, topic=topic, account=account, policy=policy, cutoff=cutoff.isoformat())
    frozen = freeze_input(**raw)
    raw.update(proposal=frozen['proposal'], documents=frozen['sources'])
    name = digest([round_id, proposal.get('proposal_id'), proposal['ticker']])
    seal(Path(directory) / (name + '.json'), raw)
    event = {k: raw[k] for k in ('topic', 'cutoff', 'documents', 'proposal')}
    seal(Path(directory) / 'forward_events' / (name + '.json'), {**event, 'event_id': name})


def freeze_input(proposal, documents, *, topic, account, policy, cutoff):
    allowed = ('ticker', 'security_name', 'direction', 'confidence', 'target_position', 'thesis',
               'evidence', 'sector', 'stop_loss', 'take_profit', 'holding_period', 'screening_quote', 'invalid_if')
    clean = {k: copy.deepcopy(proposal[k]) for k in allowed if k in proposal}
    from .market_data import MarketDataService
    if not MarketDataService.is_supported_ticker(clean.get('ticker', '')):
        raise ValueError('invalid proposal identity')
    rows = []
    for row in documents:
        if instant(row['publish_time']) > instant(cutoff) or instant(row['available_at']) > instant(cutoff):
            raise ValueError('future evidence in decision packet')
        rows.append({k: row[k] for k in ('id', 'url', 'title', 'content', 'publish_time', 'available_at')})
    source_spans(rows)  # reject ambiguous IDs before either model runs
    case = dict(proposal=clean, sources=rows, topic=topic, account=account,
                policy=policy, cutoff=cutoff)
    return {**case, 'input_hash': digest(case)}


class SingleResearcherProducer:
    def __init__(self, client):
        self.client = client

    async def decide(self, packet):
        from .model_collaboration import SPAN_REVIEW_SYSTEM, parse_span_review
        payload = {**packet, 'sources': source_spans(packet['sources'])[0]}
        raw = await self.client.chat(system='你是独立研究员。只使用冻结输入。没有前序投票；缺资料可弃权。\n'
            + SPAN_REVIEW_SYSTEM, user=json.dumps(payload, ensure_ascii=False), json_output=True, temperature=0.2)
        review = parse_span_review(raw, packet['sources'])
        if not review.get('schema_valid'):
            raise ValueError('single researcher invalid: ' + review['error'])
        return {'ticker': packet['proposal']['ticker'], 'direction': review['direction'], 'confidence': review['confidence'],
                'target_position': review['position'], 'invalid_if': review['invalid_if'], 'final_review': review,
                'decision_authority': 'single_researcher', 'action': review['action']}


class CommitteeProducer:
    def __init__(self, client):
        self.client = client

    async def decide(self, packet):
        from ..run_discussion import stage3_ic_discussion
        scope = packet['input_hash']
        self.client.remember_sources(packet['sources'], scope)
        _, decisions = await stage3_ic_discussion(self.client, None, [copy.deepcopy(packet['proposal'])], packet['topic'],
            lessons_prompt=json.dumps({'sources': packet['sources'], 'account': packet['account'], 'policy': packet['policy']},
                                     ensure_ascii=False), round_id=scope)
        if len(decisions) != 1 or not decisions[0].get('vote_quorum_met') or not decisions[0].get('final_review', {}).get('schema_valid'):
            raise ValueError('incomplete committee')
        return decisions[0]


def preflight(decision, packet):
    from ..run_discussion import preflight_committee_decisions
    from ..domain.portfolio.execution_policy import (
        ExecutionPolicyLimits, affordable_lot_quantity, approved_execution_target, cap_target_position,
    )
    from ..domain.portfolio.costs import CostSchedule
    from ..domain.portfolio.instruments import InstrumentProfile
    valid, rejected = preflight_committee_decisions([decision], set(packet['account']['positions']), str,
        min_long_confidence=packet['policy']['min_committee_confidence'])
    if not valid or valid[0]['direction'] != 'long':
        return valid, rejected
    d = valid[0]; state = packet['account']; policy = packet['policy']
    price = (packet['proposal'].get('screening_quote') or {}).get('price')
    if (type(price) not in (float, int) or not math.isfinite(price) or price <= 0
            or not state.get('valuation_complete', False)):
        return [], [{'code': 'missing_research_mark_or_valuation'}]
    nav = state['total_assets']
    marks = state.get('position_values', {})
    if not nav or nav <= 0 or set(state['positions']) - marks.keys():
        return [], [{'code': 'missing_research_mark_or_valuation'}]
    held = marks.get(d['ticker'], 0)
    fraction, _ = cap_target_position(approved_execution_target(d['target_position'], d['confidence']),
        current_position=held / nav, current_gross_exposure=sum(marks.values()) / nav,
        limits=ExecutionPolicyLimits(policy['max_single_position'], policy.get('max_gross', 1.0)))
    budget = max(0.0, nav * fraction - held)
    schedule = CostSchedule.from_mapping(policy)
    rules = (packet['proposal'].get('screening_quote') or {}).get('order_rules') or {}
    profile = InstrumentProfile.from_ticker(d['ticker'], lot_size=rules.get('lot_size', policy.get('min_unit', 100)),
        min_first_buy_size=rules.get('min_first_buy_size'), incremental_step=rules.get('incremental_step'))
    if not affordable_lot_quantity(state['cash'], price, profile, schedule, value_budget=budget):
        trade = schedule.calculate(profile, 'buy', price=price, shares=profile.minimum_order)
        return [], [{'code': 'one_lot_over_budget', 'budget': budget, 'cash': state['cash'],
                     'cost': trade.notional + trade.total}]
    return valid, rejected
