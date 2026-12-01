"""Exercise original response bytes, SQLite editions and the actual re-review wire."""
from datetime import datetime, timedelta
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest

from sovereign_hall.application.run_research_round import ResearchRoundCoordinator
from sovereign_hall.core import Document
from sovereign_hall.run_discussion import execute_durable_committee_stage, load_collaboration_sources, persist_supplement_queries
from sovereign_hall.services.database import DatabaseService
from sovereign_hall.services.etf_evidence_resolution import index_rows, resolve_etf_supplement
from sovereign_hall.services.model_collaboration import CollaborationState, CollaborativeLLM, review_committee_decision
from sovereign_hall.services.research_pair_store import blind_case, load, score
from sovereign_hall.services.spider_service import SpiderSwarm


def fixture_pdf(text):
    """One CJK PDF page with an explicit character map, readable without fixture-only dependencies."""
    lines = ['<' + line.encode('utf-16-be').hex() + '> Tj' for line in text.splitlines()]
    stream = 'BT /F 11 Tf 14 TL 1 0 0 1 55 750 Tm ' + ' T* '.join(lines) + ' ET'
    objects = ['<< /Type /Catalog /Pages 2 0 R >>', '<< /Type /Pages /Count 1 /Kids [3 0 R] >>',
        '<< /Type /Page /Parent 2 0 R /MediaBox [0 0 595 842] /Resources << /Font << /F 4 0 R >> >> /Contents 6 0 R >>',
        '<< /Type /Font /Subtype /Type0 /BaseFont /Heiti /Encoding /UniGB-UTF16-H /DescendantFonts [5 0 R] >>',
        '<< /Type /Font /Subtype /CIDFontType0 /BaseFont /Heiti /CIDSystemInfo << /Registry (Adobe) /Ordering (GB1) /Supplement 5 >> >>',
        f'<< /Length {len(stream)} >>\nstream\n{stream}\nendstream']
    pdf = '%PDF-1.7\n'
    offsets = []
    for number, obj in enumerate(objects, 1):
        offsets.append(len(pdf))
        pdf += f'{number} 0 obj\n{obj}\nendobj\n'
    xref = len(pdf)
    pdf += 'xref\n0 7\n0000000000 65535 f \n' + ''.join(f'{offset:010} 00000 n \n' for offset in offsets)
    return (pdf + f'trailer\n<< /Size 7 /Root 1 0 R >>\nstartxref\n{xref}\n%%EOF\n').encode()


async def test_originals_reach_reviewer_and_later_edition_cannot_replace_first_round(tmp_path):
    now = datetime.now().astimezone()
    day = now.date().isoformat()
    release = (now.date() - timedelta(days=1)).isoformat()
    csv_url = 'https://www.csindex.com.cn/data/yields.csv'
    pdf_url = 'https://cdn.efunds.com.cn/funds/notice.pdf'
    table = (f'发布日期,{release}\r\n指数名称,观察日期,指标口径,股息率(%)\r\n'
             f'中证红利指数,{day},TTM,4.50\r\n沪深300,{day},TTM,3.10\r\n')
    notice = f'公告送出日期：{release}\n基金主代码：159581\n跟踪标的：中证红利指数\n基金全称：测试红利基金'
    entry = 'https://search.invalid/redirect'
    def respond(request):
        if str(request.url) == entry:
            return httpx.Response(302, headers={'location': pdf_url})
        if str(request.url) == pdf_url:
            return httpx.Response(200, headers={'content-type': 'application/pdf'}, content=fixture_pdf(notice))
        assert str(request.url) == csv_url
        return httpx.Response(200, headers={'content-type': 'text/csv'}, content=table.encode('utf-8-sig'))

    spider = SpiderSwarm()
    await spider.client.aclose()
    spider.client = httpx.AsyncClient(transport=httpx.MockTransport(respond))
    spider.aggressive_search = AsyncMock(return_value=[Document(title='搜索结果', url=url,
        content='摘要不能作为原件' * 40, source='bing') for url in (csv_url, entry)])
    planner = SimpleNamespace(model='planner', chat=AsyncMock(return_value=json.dumps(dict(original_index=0,
        decision_if_supported='复核暴露', decision_if_refuted='暂缓配置', comparator='沪深300', definition='TTM'))))
    reviewer = SimpleNamespace(model='review', provider='fixture', profile='fixture', base_url='offline', chat=AsyncMock())
    llm = CollaborativeLLM(planner, reviewer, settings={}, state=CollaborationState(tmp_path/'budget.json', daily_limit=2, round_limit=2))
    db = DatabaseService(str(tmp_path/'evidence.db'))
    question = '159581跟踪指数的TTM股息率是否高于沪深300？'
    proposal = {'ticker': '159581'}
    coordinator = ResearchRoundCoordinator(db)
    try:
        await db._init_db()
        first = await coordinator.start(base_topic='ETF', research_objective='原件核对')
        async def ingest(round_id):
            return (await persist_supplement_queries(llm, spider, proposal, [question], ['股息率'],
                                                     round_id=round_id, db_service=db))['sources']
        sources = {s['url']: s for s in await ingest(first.id)}
        assert sources[csv_url]['content'] == table and sources[pdf_url]['content'] == notice
        assert sources[pdf_url]['publish_time'] == release
        assert sources[pdf_url]['publish_time_source'] == 'structured_disclosure_notice'
        ids = [s['id'] for s in sources.values()]
        frozen = await db.document_version_manifest(ids)
        await load_collaboration_sources(llm, db, first.id, [proposal])
        cutoff = datetime.now().astimezone().isoformat()
        acquire = AsyncMock()
        async def supplement(questions):
            return await resolve_etf_supplement(llm, questions, proposal=proposal, base_sources=llm.original_documents(first.id),
                                                evidence_cutoff=cutoff, decision_deadline=cutoff, acquire=acquire)
        verdict = dict(action='request_evidence', direction='hold', confidence=.6, position=0,
                       questions=[question], key_evidence=['等待原件核对'], risk_flags=[], invalid_if='资料更新', citation_ids=[])
        reviewer.chat.return_value = json.dumps({**verdict, 'action': 'reject', 'questions': []})
        decision, _, _ = await review_committee_decision(llm, proposal, {'vote_quorum_met': True}, '',
            round_id=first.id, execute_stage=execute_durable_committee_stage, supplement=supplement,
            resolution_mode=True, first_review_raw=json.dumps(verdict))
        answer = json.loads(reviewer.chat.await_args.kwargs['user'])['question_resolution']
        assert answer['status'] == 'answered' and answer['value'] == '1.40'
        assert len({b['quote_id'] for b in answer['bindings']}) == 2
        assert json.loads(json.dumps(decision['question_resolution'])) == answer and decision['final_review']['schema_valid']
        acquire.assert_not_awaited()
        original = sources[csv_url]
        assert not index_rows([{**original, 'original_format': None}], cutoff=cutoff, deadline=cutoff)
        assert not index_rows([{**original, 'publish_time': day}], cutoff=cutoff, deadline=cutoff)
        second = await coordinator.start(base_topic='ETF', research_objective='第二版')
        table = table.replace('4.50', '2.10')
        latest = next(s for s in await ingest(second.id) if s['url'] == csv_url)
        assert latest['id'] != original['id'] and latest['version_of'] == original['id']
        assert (await db.get_document(original['id']))['content'] == original['content']
        assert await db.document_version_manifest(ids) == frozen
        await load_collaboration_sources(llm, db, first.id, [proposal])
        assert {s['id'] for s in llm.original_documents(first.id)} == set(ids)
    finally:
        await db.close()
        await spider.close()


def test_off_topic_answer_cannot_receive_credit_in_blind_export(tmp_path):
    q, other = '股息率是否高于基准？', '基金全称是什么？'
    review = {'key_evidence': ['基金全称为测试基金'], 'citations': []}
    results = {arm: dict(status='completed', questions=[q, other], final_review=review) for arm in ('candidate', 'control')}
    results['candidate']['answer'] = dict(question={'original_index': 1, 'original_text': other},
        value={'fund_name': '测试基金'}, status='answered', bindings=[], reason_code='fields_verified')
    packet = blind_case(tmp_path, 'case', results, q)
    mapping = load(tmp_path/'case'/'mapping.json')
    labels = {label: dict(correct=arm == 'candidate', false_confirmation=False, used_in_review=False,
                          critical_error=False, proper_unknown=False, reason='已核对题目') for label, arm in mapping.items()}
    for label, arm in mapping.items():
        view = packet['arms'][label]
        assert set(view['answer']) == {'statements', 'references'}
        if arm == 'candidate':
            assert view['questions_addressed'] == [other] and not view['addresses_rubric']
    with pytest.raises(ValueError, match='frozen evaluation question'):
        score(tmp_path, [packet], [{'case_id': 'case', 'arms': labels}])
