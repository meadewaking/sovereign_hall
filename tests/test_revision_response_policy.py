"""Candidate safety/economic contracts. Synthetic cases are not return evidence."""
from dataclasses import replace
from datetime import datetime
import json

import pytest

from sovereign_hall.services.revision_response_policy import (
    RevisionPolicy, screen_revision, compile_plan,
)


CUTOFF = '2026-11-06T14:02:01+08:00'


def inputs(policy=RevisionPolicy()):
    new = dict(stockCode='600000', stockName='测试公司', orgCode='broker1',
               infoCode='new', publishDate='2026-11-06 00:00:00.000',
               predictThisYearEps='1.25', predictNextYearEps='1.3')
    old = dict(new, infoCode='old', publishDate='2026-10-26 00:00:00.000',
               predictThisYearEps='1', predictNextYearEps='1.2')
    receipt = dict(status=200, captured_at='2026-11-06T14:00:00+08:00',
                   payload=dict(currentYear=2026, hits=2, data=[new, old]))
    screen = screen_revision(new, receipt, cutoff=CUTOFF, policy=policy)
    refs = [dict(report_id=r['infoCode'], ticker='600000', fiscal_year=2026,
                 url='https://example.test/'+r['infoCode']+'.pdf', sha256='a'*64,
                 captured_at='2026-11-06T14:01:00+08:00', eps_and_share_basis_verified=True)
            for r in (new, old)]
    evidence = dict(primary_reports=refs, corporate_action_comparable=True, verified_calendar=True,
        expected_pre_event_session='2026-11-05',
        baseline=dict(session='2026-11-05', stock_ticker='600000', benchmark_ticker='510300',
                      stock_close=7, benchmark_close=4, source_receipt_sha256='b'*64,
                      captured_at='2026-11-06T14:01:00+08:00'))
    quotes = {t:dict(ticker=t, name=n, price=p, source='sina_realtime_quote',
                    quoted_at='2026-11-06T14:01:00+08:00', fetched_at='2026-11-06T14:01:10+08:00')
              for t,n,p in [('600000','测试公司',7.2),('510300','沪深300ETF',4)]}
    state = dict(total_assets=10000, cash=10000, positions=[], trades_today=0, quotes=quotes,
        execution_policy=dict(execution_mode='simulation', max_daily_trades=5, max_single_position=1, trading_fee=.0003,
            minimum_commission=5, stamp_duty=.0005, etf_stamp_duty=0, slippage_rate=.0005))
    return new, receipt, screen, evidence, state


def test_same_broker_same_year_and_strict_prior_day():
    new, receipt, _, _, _ = inputs()
    # An attractive cross-broker or same-day forecast is never the comparator.
    receipt['payload']['data'] += [dict(new, orgCode='other', infoCode='peer', predictThisYearEps='.1'),
        dict(new, infoCode='same_day', predictThisYearEps='.01')]
    result = screen_revision(new, receipt, cutoff=CUTOFF)
    assert result['old_report']['infoCode'] == 'old'
    assert result['eps_revision'] == .25
    assert result['publication_time_precision'] == 'day_only'
    assert result['available_after'] == receipt['captured_at']


@pytest.mark.parametrize('change', ['year','future_receipt','future_report','disagree','unsupported','missing_broker','naive_time'])
def test_bad_identity_or_information_time_closes_screen(change):
    new, receipt, _, _, _ = inputs()
    if change == 'year': receipt['payload']['currentYear'] = 2027
    elif change == 'future_receipt': receipt['captured_at'] = '2026-11-06T14:03:00+08:00'
    elif change == 'future_report': new['publishDate'] = '2026-11-07'
    elif change == 'disagree': new = dict(new, predictThisYearEps='5')
    elif change == 'unsupported': new['stockCode'] = '510300'
    elif change == 'missing_broker': new['orgCode'] = ''
    elif change == 'naive_time': receipt['captured_at'] = '2026-11-06T14:00:00'
    result = screen_revision(new, receipt, cutoff=CUTOFF)
    assert result['action'] == 'PASS' and result['code'] == 'invalid_input'


@pytest.mark.parametrize('old_eps', ['0','-1','NaN',None])
def test_loss_to_profit_is_not_a_percentage_upgrade(old_eps):
    new, receipt, _, _, _ = inputs()
    receipt['payload']['data'][1]['predictThisYearEps'] = old_eps
    assert screen_revision(new, receipt, cutoff=CUTOFF)['code'] == 'nonpositive_or_missing_eps'


def test_old_pair_and_conflicting_previous_day_fail_instead_of_cherry_pick():
    new, receipt, _, _, _ = inputs()
    receipt['payload']['data'][1]['publishDate'] = '2026-05-01'
    assert screen_revision(new, receipt, cutoff=CUTOFF)['code'] == 'no_recent_same_broker_pair'
    _, receipt, _, _, _ = inputs()
    receipt['payload']['data'].append(dict(receipt['payload']['data'][1], infoCode='conflict', predictThisYearEps='.8'))
    assert screen_revision(new, receipt, cutoff=CUTOFF)['code'] == 'ambiguous_previous_day_forecasts'


def test_next_year_decline_rejects_current_year_upgrade():
    new, receipt, _, _, _ = inputs()
    new['predictNextYearEps'] = '1'
    assert screen_revision(new, receipt, cutoff=CUTOFF)['code'] == 'next_year_forecast_declines'


def test_positive_screen_is_not_authenticated_or_executable():
    _, _, screen, _, _ = inputs()
    result = compile_plan(screen, {}, {})
    assert result['action'] == 'RESEARCH'
    assert not result['executable'] and not result['approved']
    assert not screen['original_reports_authenticated']


def test_same_report_pair_is_one_opportunity_across_observation_cutoffs():
    new, receipt, screen, evidence, state = inputs()
    again = screen_revision(new, receipt, cutoff='2026-11-06T14:02:02+08:00')
    assert screen['opportunity_id'] == again['opportunity_id']
    state['seen_opportunity_ids'] = [screen['opportunity_id']]
    result = compile_plan(again, evidence, state)
    assert result['action'] == 'PASS' and result['code'] == 'already_observed_opportunity'


def test_compiler_subtracts_full_costs_and_freezes_one_contract():
    _, _, screen, evidence, state = inputs()
    result = compile_plan(screen, evidence, state)
    assert result['action'] == 'POLICY_PLAN'
    econ = result['economics']
    assert econ['scenario_target_price'] == 8.75
    assert econ['buy_fee'] == pytest.approx(5.36)
    assert econ['net_scenario_gain'] == pytest.approx(143.765)
    assert econ['net_scenario_loss'] == pytest.approx(68.6224)
    assert econ['net_scenario_reward_risk'] == pytest.approx(143.765/68.6224)
    assert econ['notional'] + econ['buy_fee'] <= 1000
    assert result['contract']['holding_calendar_days'] == 30
    assert result['contract']['calibrated_probability'] is None
    assert result == compile_plan(screen, evidence, state)
    assert not result['return_evidence'] and not result['executable']


@pytest.mark.parametrize('change', ['primary_id','primary_year','primary_unverified','primary_late',
    'corporate_action','calendar','same_day_baseline','wrong_session','wrong_ticker',
    'stale_quote','future_fetch','future_tick','uncontrolled_quote','wrong_name','positions','policy_drift',
    'invented_session','live_mode','negative_fills'])
def test_missing_or_inconsistent_evidence_never_produces_plan(change):
    _, _, screen, evidence, state = inputs()
    if change == 'primary_id': evidence['primary_reports'][0]['report_id'] = 'other'
    elif change == 'primary_year': evidence['primary_reports'][0]['fiscal_year'] = 2027
    elif change == 'primary_unverified': evidence['primary_reports'][0]['eps_and_share_basis_verified'] = False
    elif change == 'primary_late': evidence['primary_reports'][0]['captured_at'] = '2026-11-06T14:03:00+08:00'
    elif change == 'corporate_action': evidence['corporate_action_comparable'] = False
    elif change == 'calendar': evidence['verified_calendar'] = False
    elif change == 'same_day_baseline': evidence['baseline']['session'] = evidence['expected_pre_event_session'] = '2026-11-06'
    elif change == 'wrong_session': evidence['baseline']['session'] = '2026-11-04'
    elif change == 'wrong_ticker': evidence['baseline']['stock_ticker'] = '000001'
    elif change == 'stale_quote': state['quotes']['600000']['quoted_at'] = '2026-11-06T13:00:00+08:00'
    elif change == 'future_fetch': state['quotes']['600000']['fetched_at'] = '2026-11-06T14:03:00+08:00'
    elif change == 'future_tick': state['quotes']['600000']['quoted_at'] = '2026-11-06T14:02:02+08:00'
    elif change == 'uncontrolled_quote': state['quotes']['600000']['source'] = 'caller_guess'
    elif change == 'wrong_name': state['quotes']['600000']['name'] = '其他证券'
    elif change == 'positions': state['positions'] = [{'ticker':'600000','shares':100}]
    elif change == 'policy_drift': screen['policy']['budget_fraction'] = .8
    elif change == 'invented_session': evidence['baseline']['session'] = evidence['expected_pre_event_session'] = '2026-11-04'
    elif change == 'live_mode': state['execution_policy']['execution_mode'] = 'live'
    elif change == 'negative_fills': state['trades_today'] = -1
    assert compile_plan(screen, evidence, state)['action'] == 'RESEARCH'


def test_cost_hurdle_daily_limit_and_loss_budget_are_separate_rejections():
    _, _, screen, evidence, state = inputs()
    evidence['baseline']['stock_close'] = 5.8  # target=7.25, gross upside < fees
    assert compile_plan(screen, evidence, state)['code'] == 'priced_response_or_cost_hurdle'
    _, _, screen, evidence, state = inputs()
    state['trades_today'] = 5
    assert compile_plan(screen, evidence, state)['code'] == 'daily_limit'
    policy = replace(RevisionPolicy(), maximum_loss_fraction_nav=.005)
    _, _, screen, evidence, state = inputs(policy)
    assert compile_plan(screen, evidence, state, policy=policy)['code'] == 'scenario_loss_budget'


def test_benchmark_response_is_explicit_assumption_and_budget_never_inflates():
    _, _, screen, evidence, state = inputs()
    state['quotes']['510300']['price'] = 4.1
    result = compile_plan(screen, evidence, state)
    assert result['economics']['scenario_target_price'] == pytest.approx(8.96875)
    assert 'benchmark beta=1' in result['contract']['assumptions']
    state['quotes']['600000']['price'] = 12
    result = compile_plan(screen, evidence, state)
    assert result['code'] == 'lot_or_cost_blocked' and result['budget'] == 1000


def test_star_first_buy_needs_200_and_cannot_raise_budget():
    _, _, screen, evidence, state = inputs()
    screen['ticker'] = screen['new_report']['stockCode'] = screen['old_report']['stockCode'] = '688001'
    for ref in evidence['primary_reports']: ref['ticker'] = '688001'
    evidence['baseline']['stock_ticker'] = '688001'
    state['quotes']['688001'] = state['quotes'].pop('600000')
    state['quotes']['688001']['ticker'] = '688001'
    result = compile_plan(screen, evidence, state)
    assert result['code'] == 'lot_or_cost_blocked'
    assert result['minimum_first_buy_shares'] == 200


@pytest.mark.asyncio
async def test_independent_capture_freezes_source_slice_before_history_and_never_reads_prices(tmp_path, monkeypatch):
    import httpx
    from sovereign_hall.scripts import run_revision_response_experiment as driver
    class FrozenDatetime(datetime):
        @classmethod
        def now(cls, tz=None):
            value = cls.fromisoformat(CUTOFF)
            return value.astimezone(tz) if tz else value
    monkeypatch.setattr(driver, 'datetime', FrozenDatetime)
    directory = tmp_path/'capture'
    new, receipt, _, _, _ = inputs()
    rows = [dict(new, stockCode=f'600{i:03}', stockName=f'公司{i}', infoCode=f'report{i}') for i in range(25)]
    # Duplicate and ETF rows cannot alter the 20-issuer selection. No return
    # or price endpoint is offered; a cheaper/later issuer cannot be sought.
    discovery = [rows[0], dict(new,stockCode='510300'), rows[0], *rows[1:]]
    requested = []
    def handler(request):
        assert request.url.host == 'reportapi.eastmoney.com'
        code = request.url.params.get('code')
        if code:
            frozen = json.loads((directory/'selection.json').read_text())
            assert len(frozen['reports']) == 20
            data = [r for r in rows if r['stockCode'] == code]
        else:
            data = discovery
        requested.append(code)
        return httpx.Response(200, json=dict(currentYear=2026, hits=len(data), TotalPage=1, data=data))
    original = httpx.AsyncClient
    monkeypatch.setattr(httpx, 'AsyncClient', lambda **kwargs: original(transport=httpx.MockTransport(handler), **kwargs))
    await driver.capture(directory)
    selected = json.loads((directory/'selection.json').read_text())
    assert [r['stockCode'] for r in selected['reports']] == [r['stockCode'] for r in rows[:20]]
    assert len(requested) == 21 and requested[0] is None
    output = tmp_path/'screen.json'
    driver.evaluate(directory, output)
    result = json.loads(output.read_text())
    assert result['execution_intents'] == result['fills'] == result['production_writes'] == 0
    assert not result['return_window_started'] and not result['control_model_run']
    before = output.read_bytes()
    with pytest.raises(RuntimeError, match='overwritten'):
        driver.evaluate(directory, output)
    assert output.read_bytes() == before
