import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from sovereign_hall.services.etf_evidence_contract import bind_for_review, resolve_question, validate_question_plan
from sovereign_hall.services.etf_evidence_resolution import index_rows, resolve_etf_supplement
from sovereign_hall.services.research_pair_store import blind_case, capture, load, read_case, score
from sovereign_hall.services.decision_comparison import freeze_input, preflight


NOW = '2026-11-26T12:00:00+08:00'
PLAN = dict(original_index=0, decision_if_supported='复核指数暴露', decision_if_refuted='保留现金')
IDENTITY = {'ticker': '159581', 'purpose': 'security_identity_only', 'captured_at': NOW,
            'tracked_index': '中证红利指数', 'source_sha256': 'a'*64}
PROPOSAL = {'ticker': '159581', 'screening_quote': {'fund_identity': IDENTITY}}


def spec(question, **kwargs):
    return validate_question_plan({**PLAN, **kwargs}, original_questions=[question], ticker='159581', as_of=NOW)


async def test_existing_identity_answers_without_search_and_defers_other_question():
    llm = SimpleNamespace(chat=AsyncMock(return_value=json.dumps(PLAN)))
    acquire = AsyncMock()
    result = await resolve_etf_supplement(llm, ['159581的跟踪指数是什么？', '当前股息率是否有优势？'],
        proposal=PROPOSAL, base_sources=[], evidence_cutoff=NOW, decision_deadline=NOW, acquire=acquire)
    assert result['resolution']['value'] == {'tracked_index': '中证红利指数'}
    assert result['resolution']['bindings'][0]['use_scope'] == 'identity_only'
    assert result['deferred_questions'] == ['当前股息率是否有优势？']
    acquire.assert_not_awaited()


def test_compound_original_is_not_replaced_by_easier_identity_subquestion():
    q = spec('请提供159581的跟踪指数和当前流动性是否足以退出')
    assert resolve_question(q, PROPOSAL)['status'] == 'unknown'
    assert resolve_question(q, {'ticker': '159581', 'screening_quote': {
        'fund_identity': {**IDENTITY, 'ticker': '159328'}}})['bindings'] == []


def test_index_spread_requires_comparable_visible_source_and_preserves_conflicts():
    q = spec('159581跟踪指数的TTM股息率是否高于沪深300？', comparator='沪深300', definition='TTM')
    doc = dict(id='src', original_format='index_csv', publish_time=NOW, crawled_at=NOW, url='https://www.csindex.com.cn/index.csv',
               content='指数名称,观察日期,指标口径,股息率(%)\n中证红利指数,2026-11-26,TTM,4.50\n沪深300,2026-11-26,TTM,3.10')
    rows = index_rows([doc], cutoff=NOW, deadline=NOW)
    resolved = resolve_question(q, PROPOSAL, rows)
    assert resolved['value'] == '1.40'
    assert bind_for_review(resolved, [doc])['bindings'][-1]['quote_id']
    assert bind_for_review(resolved, [{**doc, 'content': doc['content'][:24]}])['status'] == 'unknown'
    assert resolve_question(q, PROPOSAL, [rows[0]])['status'] == 'unknown'
    assert resolve_question(q, PROPOSAL, [*rows, {**rows[0], 'value': '2.0'}])['status'] == 'conflicting'
    assert not index_rows([{**doc, 'publish_time': '2026-11-27T12:00:00+08:00'}], cutoff=NOW, deadline=NOW)


def test_market_snapshot_does_not_substitute_for_impact_and_rejects_stale_marks():
    snap = dict(ticker='159581', source='tencent', quoted_at=NOW, fetched_at=NOW, premium_pct=0)
    proposal = {**PROPOSAL, 'screening_quote': {'snapshot': snap}}
    assert resolve_question(spec('折溢价是多少？'), proposal)['value'] == {'premium_pct': 0}
    assert resolve_question(spec('折溢价和退出冲击成本是多少？'), proposal)['status'] == 'unknown'
    snap['quoted_at'] = '2026-11-25T12:00:00+08:00'
    assert resolve_question(spec('折溢价是多少？'), proposal)['status'] == 'unknown'


def test_blind_scoring_requires_all_failures_and_protects_case_hash(tmp_path):
    packet = {'round_id': 'r1', 'proposal': PROPOSAL, 'sources': []}
    path = capture(tmp_path, packet, 'raw', sources=[], settings={})
    key = read_case(path)['case_id']
    result = {'control': {'status':'failed'}, 'candidate': {'status':'completed', 'questions':['fund identity'],
                                                           'final_review': {'key_evidence': ['同代码基金合同载明跟踪指数']}}}
    blind = blind_case(tmp_path, key, result, 'fund identity')
    with pytest.raises(ValueError):
        score(tmp_path, [blind], [])
    mapping = load(tmp_path / key / 'mapping.json')
    labels = [{'case_id': key, 'arms': {k: dict(correct=v=='candidate', false_confirmation=False,
        critical_error=False, proper_unknown=False, used_in_review=v=='candidate', reason='verified original') for k,v in mapping.items()}}]
    assert score(tmp_path, [blind], labels)['only_correct']['candidate'] == 1
    env = load(path); env['case']['packet']['round_id'] = 'another'; path.write_text(json.dumps(env))
    with pytest.raises(ValueError):
        read_case(path)


def test_same_input_preflight_rejects_one_lot_with_fees_and_drops_prior_vote():
    raw = dict(topic='ETF', account={'positions': {}, 'cash':10000, 'total_assets':10000,'valuation_complete':True},
               policy={'min_committee_confidence':0.55, 'max_single_position':1},cutoff=NOW)
    packet = freeze_input({'ticker':'159581','vote_summary':'private','screening_quote':{'price':100}}, [], **raw)
    assert 'vote_summary' not in packet['proposal']
    decision = dict(ticker='159581', direction='long', confidence=1, target_position=1)
    assert preflight(decision, packet)[1][0]['code'] == 'one_lot_over_budget'
    with pytest.raises(ValueError, match='future evidence'):
        freeze_input(PROPOSAL, [{'publish_time': '2026-11-27T12:00:00+08:00'}], **raw)
