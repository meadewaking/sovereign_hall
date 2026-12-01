"""Material holding boundaries: attribution, source identity, fees and override."""
from copy import deepcopy
from datetime import datetime, timedelta
import json

import pytest

from sovereign_hall.core.config import get_config
from sovereign_hall.domain.portfolio.costs import CostSchedule
from sovereign_hall.services.holding_thesis_review import (
    build_packet, compile_thesis, finalize, run_review,
)


@pytest.fixture
def data():
    cutoff = '2026-11-10T14:10:00+08:00'
    policy = deepcopy(get_config().get('simulation'))
    quote = dict(ticker='512800', name='银行ETF',price=.886,
        source='tencent_realtime_quote',quoted_at=cutoff,fetched_at=cutoff)
    return dict(state=dict(cutoff=cutoff,policy=policy,cash=7000.,total_assets=8594.8,
        positions=[dict(ticker='512800',shares=1800,avg_cost=.875,
            opened_at='2026-10-20T09:30:11',contract_source=None)],quotes={'512800':quote}),
        identity=dict(ticker='512800',name='测试银行ETF',market='sh',kind='etf',
            underlying_index=dict(ticker='399986',name='中证银行指数'),evidence_ids=['fund']),
        documents=[dict(id='fund',content='测试银行ETF，代码512800，跟踪标的为中证银行指数。',
            metadata=dict(subject='fund',subject_ticker='512800',url='https://example.test/fund',
                crawled_at=cutoff,time_basis='static_identity_observed_now'))])


def judgment():
    return dict(action='RESEARCH',thesis_status='UNRESOLVED',thesis='缺少可验证的新增定价机制',
        price_assessment='身份已确认，当前估值不足以证明短期回报',mechanism='需基金层面可验证的传导',
        falsifier='新增数据未能支持该机制',citations=[dict(source_id='fund',quote='跟踪标的为中证银行指数')],
        observations=[dict(metric='本基金相对指数跟踪偏离',source='基金管理人跟踪误差报告',
            hold_if='偏离在既定目标内且假说仍被支持',exit_if='持续超出目标且传导失效',decision_effect='复核持有或退出')],
        review_at='2026-11-12T14:10:00+08:00',scenario=None,reason='隔离研究，尚无交易依据')


def test_legacy_entry_not_reconstructed_and_control_is_actual_protection(data):
    packet=build_packet(data)
    assert packet['entry_contract_status']=='legacy_absent'
    assert packet['protective_review']['action']=='hold'
    assert packet['event_id']=='512800:2026-10-20T09:30:11'
    assert packet['original_protective_deadline']=='2026-11-19T09:30:11+08:00'
    result=finalize(compile_thesis(json.dumps(judgment()),packet),json.dumps(dict(
        verdict='ACCEPT',findings='未决研究状态可回链',unsupported_claims=[],
        citations=judgment()['citations'])),packet)
    contract=result['prospective_research_contract']
    assert contract['effective_from']=='not_activated'
    assert contract['entry_contract_reconstructed'] is False
    assert result['operational_action']=='RESEARCH'
    assert result['executable'] is False


def test_scenario_compares_two_future_choices_without_sunk_buy_cost(data):
    packet=build_packet(data)
    value=judgment()
    value.update(action='HOLD',thesis_status='SUPPORTED',observations=[],scenario=dict(
        support_price=1.,adverse_price=.8,basis=value['citations'],assumptions='接口测试情景，不代表价格预测'))
    result=compile_thesis(json.dumps(value),packet)
    cost=CostSchedule.from_mapping(data['state']['policy'])
    liquidation_now=1800*.886-cost.calculate('512800','sell',price=.886,shares=1800).total
    liquidation_future=1800-cost.calculate('512800','sell',price=1.,shares=1800).total
    assert result['scenario_economics']['support_price']['delta_vs_sell_now']==pytest.approx(liquidation_future-liquidation_now)
    assert not packet['economics']['sunk_entry_fees_included']
    assert result['scenario_economics']['support_price']['probability'] is None


@pytest.mark.parametrize('mutation,match',[
    (lambda d:d['state']['quotes']['512800'].update(quoted_at='2026-11-10T14:00:00+08:00'),'controlled quote'),
    (lambda d:d['state'].update(total_assets=9000.),'consistent account'),
    (lambda d:d['identity'].update(kind='a_share'),'identity mismatch'),
    (lambda d:d['identity'].update(market='sz'),'identity mismatch'),
    (lambda d:d['documents'][0]['metadata'].update(subject_ticker='512700'),'different fund'),
    (lambda d:d['documents'][0].update(content='测试银行ETF代码512800，跟踪沪深300指数。'),'relation absent'),
    (lambda d:d['documents'][0]['metadata'].update(crawled_at='2026-11-11T14:10:00+08:00'),'availability'),
    (lambda d:d['state']['policy'].update(execution_mode='live'),'protections'),
    (lambda d:d['state']['policy'].update(max_daily_trades=6),'protections'),
])
def test_material_input_rejections(data,mutation,match):
    mutation(data)
    with pytest.raises(ValueError,match=match):build_packet(data)


@pytest.mark.parametrize('mutation,match',[
    (lambda v:v.update(review_at='2026-11-20T14:10:00+08:00'),'deadline'),
    (lambda v:v.update(thesis_status='SUPPORTED'),'unresolved'),
    (lambda v:v['citations'][0].update(quote='不存在的精确原文引证'),'absent'),
    (lambda v:v['observations'][0].update(exit_if=v['observations'][0]['hold_if']),'opposing'),
    (lambda v:v.update(observations=[]),'allocates'),
])
def test_rejects_unbounded_or_untraceable_research(data,mutation,match):
    value=judgment();mutation(value)
    with pytest.raises(ValueError,match=match):compile_thesis(json.dumps(value),build_packet(data))


def test_independent_rejection_cannot_activate_contract(data):
    packet=build_packet(data)
    result=finalize(compile_thesis(json.dumps(judgment()),packet),json.dumps(dict(
        verdict='REJECT',findings='补证不改变行动',unsupported_claims=['方向未对应可验证差异'],
        citations=judgment()['citations'])),packet)
    assert result['accepted'] is False
    assert result['prospective_research_contract'] is None
    assert result['operational_action']=='RESEARCH'


@pytest.mark.asyncio
async def test_hard_exit_overrides_without_model_calls(data):
    data['state']['positions'][0]['avg_cost']=1.
    packet=build_packet(data)
    assert packet['protective_review']['action']=='exit'
    class Forbidden:
        async def chat(self,**kwargs):raise AssertionError('hard exit cannot wait for model')
    events=[]
    async def record(role,payload):events.append((role,payload))
    result=await run_review(Forbidden(),Forbidden(),packet,record=record)
    assert result['operational_action']=='EXIT'
    assert result['protective_override']
    assert result['executable'] is False


@pytest.mark.asyncio
async def test_reviewer_cannot_promote_compiler_rejection(data):
    packet=build_packet(data)
    value=judgment();value['citations'][0]['quote']='不存在的精确原文引证'
    class Research:
        async def chat(self,**kwargs):return json.dumps(value)
    class Reviewer:
        calls=0
        async def chat(self,**kwargs):
            self.calls+=1
            return json.dumps(dict(verdict='ACCEPT',findings='不能覆盖确定性拒绝',
                unsupported_claims=[],citations=judgment()['citations']))
    reviewer=Reviewer()
    async def record(*args):pass
    result=await run_review(Research(),reviewer,packet,record=record)
    assert reviewer.calls==1
    assert result['accepted'] is False
    assert result['prospective_research_contract'] is None
    assert result['operational_action']=='RESEARCH'
    assert result['executable'] is False


def test_single_constituent_cannot_substitute_for_fund_evidence(data):
    packet=build_packet(data)
    packet['sources']['issuer']=dict(id='issuer',content='单一银行利润大增，无法代表全部基金。',
        metadata=dict(subject='constituent',url='https://example.test/issuer'))
    value=judgment();value['citations']=[dict(source_id='issuer',quote='单一银行利润大增，无法代表全部基金')]
    with pytest.raises(ValueError,match='constituent alone'):
        compile_thesis(json.dumps(value),packet)
