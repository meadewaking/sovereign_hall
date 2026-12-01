import json
from datetime import datetime
from pathlib import Path
import subprocess
import sys
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from sovereign_hall.core.config import get_config
from sovereign_hall.services import evidence_pair_worker as worker
from sovereign_hall.services.continuous_evaluation import ZONE
from sovereign_hall.services.database import DatabaseService
from sovereign_hall.services.research_pair_store import capture, load
from sovereign_hall.services.research_forward import ResearchForward


async def test_native_first_request_fork_old_source_and_offline_replay(tmp_path, monkeypatch):
    start = '2026-11-26T14:00:00+08:00'
    identity = dict(ticker='159581', purpose='security_identity_only', captured_at=start, source_sha256='a'*64,
                    tracked_index='中证红利指数')
    proposal = dict(ticker='159581', screening_quote={'fund_identity':identity})
    p = dict(proposal=proposal, sources=[], round_id='r', learned_context='', research_committee={
        'vote_quorum_met':True}, discussion='frozen dissent', simulation_policy=get_config().get('simulation'))
    request = dict(action='request_evidence', direction='hold', confidence=0.5, position=0, risk_flags=[],
                   key_evidence=['缺身份'], invalid_if='重新核对基金身份', questions=['159581跟踪指数是什么？', '当前股息率相对基准是多少？'], citation_ids=[])
    case = dict(packet=p, first_review_raw=json.dumps(request), captured_at=start, sources=[],
                settings={'research_profile':'research','review_profile':'review'})
    controls = {'research': 'research', 'review': 'review'}
    class FakeModel:
        def __init__(self, profile, **kwargs):
            self.model = self.profile = controls[profile]; self.provider = 'openai'; self.base_url = ''
        async def chat(self, **kwargs):
            if self.profile == 'review':
                packet = json.loads(kwargs['user'])
                assert packet['question_resolution']['status'] == 'answered'
                return json.dumps({**request,'action':'reject','questions':[]})
            if kwargs.get('json_array_output'):
                return '["identity"]'
            return json.dumps(dict(original_index=0, decision_if_supported='评估暴露',decision_if_refuted='放弃'))
        def get_stats(self): return {'total_cost':0}
        async def close(self): pass
    class FakeSpider:
        def __init__(self, **kwargs): self.client = SimpleNamespace(event_hooks={'request':[]})
        async def aggressive_search(self, queries, **kwargs): return []
        async def close(self): pass
    from sovereign_hall.services import llm_client, spider_service
    monkeypatch.setattr(llm_client, 'LLMClient', FakeModel)
    monkeypatch.setattr(spider_service, 'SpiderSwarm', FakeSpider)
    limits = dict(input_bytes=200000, output_tokens=2000, seconds=10, http_requests=3, max_estimated_usd=1)
    pricing = get_config().get('pricing')['openai']
    for name in controls: monkeypatch.setitem(pricing, name, {'input_per_1k':0,'output_per_1k':0})
    for arm in ('control','candidate'):
        folder = tmp_path / arm; folder.mkdir()
        result = await worker.run_arm(case, arm, folder, limits)
        assert result['status'] == 'completed', result
        assert result['usage']['review_calls'] == int(arm == 'candidate')
        if arm == 'candidate':
            assert result['evidence_gaps'] == ['当前股息率相对基准是多少？']
        replay = tmp_path / ('replay_' + arm); replay.mkdir()
        again = await worker.run_arm(case, arm, replay, limits, folder)
        assert again['final_review'] == result['final_review']
        assert again['answer'] == result['answer']
        manifest = capture(tmp_path / 'spool', p, case['first_review_raw'], settings=case['settings'], sources=[], captured_at=start)
        dest = tmp_path / 'offline' / arm
        script = Path(__file__).resolve().parents[1] / 'scripts/run_etf_evidence_pair.py'
        subprocess.run([sys.executable, str(script), '_worker', str(manifest), arm, str(dest),
                        json.dumps(limits), str(folder)], check=True, timeout=30)
        receipt = load(dest / 'result.json')
        assert receipt['status'] == 'completed', receipt
        assert receipt['final_review'] == result['final_review']


async def test_forward_distinct_rulings_and_idempotent_intents(tmp_path):
    now = lambda: datetime.now(ZONE).isoformat()
    def quote(ticker):
        return dict(ticker=ticker, price=2, source='controlled_test',quoted_at=now(),fetched_at=now(),is_realtime=True)
    market = SimpleNamespace(is_trading_day=AsyncMock(return_value=False), is_market_open=AsyncMock(return_value=False),
        get_current_quote=AsyncMock(side_effect=quote),get_execution_quote=AsyncMock(side_effect=quote))
    db = DatabaseService(str(tmp_path / 'registry.db')); await db._init_db()
    engine = ResearchForward(db, market, root=tmp_path, policy=get_config().get('simulation'))
    try:
        await engine.initialize()
        seen = []
        async def produce(raw, strategy, directory):
            seen.append(directory)
            if strategy == 'committee': return {'status':'failed','error':'model_timeout'}
            return {'status':'completed','actions':[dict(ticker='159581',direction='long', confidence=.9,target_position=.1)]}
        event = dict(event_id='source-1',cutoff=now(), topic='etf',documents=[],proposal=dict(ticker='159581'))
        await engine.observe(event, produce)
        assert len(seen) == 3
        await engine.observe(event, produce)
        assert len(seen) == 3
        for name, count in [('control',0),('candidate',1)]:
            async with engine.books[name].db_service._connection.execute('SELECT COUNT(*) FROM execution_intents') as cur:
                assert (await cur.fetchone())[0] == count
        with pytest.raises(ValueError,match='conflicting'):
            await engine.observe({**event,'topic':'changed'}, produce)
        original_batch = engine._batch
        async def crash_before_quote(extra=(), *, execution=False):
            if execution:
                raise RuntimeError('simulated process loss')
            return await original_batch(extra)
        engine._batch = crash_before_quote
        with pytest.raises(RuntimeError, match='simulated process loss'):
            await engine.observe({**event,'event_id':'source-2'}, produce)
        engine._batch = original_batch
        await engine.recover()
        assert len(seen) == 6
        async with engine.books['candidate'].db_service._connection.execute('SELECT COUNT(*) FROM execution_intents') as cur:
            assert (await cur.fetchone())[0] == 2
    finally:
        await engine.close(); await db.close()
