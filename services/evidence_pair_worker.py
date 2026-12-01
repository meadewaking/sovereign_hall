"""One isolated native recheck. Replay validates prompts and performs no I/O to providers."""
from __future__ import annotations

import asyncio
from datetime import timedelta
import json

from .etf_evidence_contract import digest, instant
from .research_pair_store import load, seal


class ModelWire:
    def __init__(self, role, profile, out, replay, limits):
        self.role, self.profile, self.out, self.replay = role, profile, out, replay
        self.limits = limits
        self.client = None
        self.model = profile
        self.provider = 'offline'
        self.base_url = ''
        self.calls = 0
        self.attempts = 0
        if replay is None:
            from .llm_client import LLMClient
            self.client = LLMClient(profile=profile, max_retries=0, max_concurrent=1)
            self.model, self.provider, self.base_url = self.client.model, self.client.provider, self.client.base_url
            transport = getattr(self.client, '_http_client', None)
            if transport:
                async def reserve(request):
                    if self.attempts:
                        raise RuntimeError('gateway retry would exceed transport budget')
                    self.attempts += 1
                transport.event_hooks['request'].append(reserve)
        elif (replay / (role + '.json')).exists():
            self.model = load(replay / (role + '.json'))['model']

    async def chat(self, **kwargs):
        if self.calls:
            raise RuntimeError('one transport call per role and arm')
        self.calls += 1
        kwargs['max_tokens'] = min(self.limits['output_tokens'], kwargs.get('max_tokens', self.limits['output_tokens']))
        size = len(json.dumps(kwargs, ensure_ascii=False).encode())
        if size > self.limits['input_bytes']:
            raise RuntimeError('prompt exceeds reserved input budget')
        if self.client:
            from ..core.config import get_config
            rates = get_config().get('pricing', {}).get(self.provider, {}).get(self.model)
            if not rates:
                raise RuntimeError('unknown model pricing')
            # Conservative bound per role: UTF-8 byte count plus chat framing;
            # reserve half the per-arm budget before each possible request.
            reserved = ((size + 512) * rates['input_per_1k'] + kwargs['max_tokens'] * rates['output_per_1k']) / 1000
            if reserved > self.limits['max_estimated_usd'] / 2:
                raise RuntimeError('estimated cost reservation exceeds budget')
        key = digest(kwargs)
        name = self.role + '.json'
        if self.replay is not None:
            receipt = load(self.replay / name)
            if receipt['request_hash'] != key:
                raise ValueError('replay request differs: ' + self.role)
        else:
            answer = await self.client.chat(**kwargs)
            receipt = dict(request_hash=key, response=answer, model=self.model,
                           usage=self.client.get_stats())
        seal(self.out / name, receipt)
        return receipt['response']


async def run_arm(case, arm, out, limits, replay=None):
    from ..application.run_research_round import ResearchRoundCoordinator
    from ..core.config import get_config
    from ..run_discussion import execute_durable_committee_stage, persist_supplement_queries
    from .database import DatabaseService
    from .etf_evidence_resolution import resolve_etf_supplement
    from .model_collaboration import CollaborativeLLM, CollaborationState, review_committee_decision
    from .review_citations import source_spans

    p, settings = case['packet'], case['settings']
    get_config().set('simulation', p['simulation_policy'])
    wires = [ModelWire(role, settings[role + '_profile'], out, replay, limits) for role in ('research', 'review')]
    llm = CollaborativeLLM(*wires, settings=settings, state=CollaborationState(out / 'budget.json', daily_limit=1, round_limit=1))
    db = DatabaseService(str(out / 'evidence.db'))
    spider = None
    http = []
    try:
        await db._init_db()
        local = await ResearchRoundCoordinator(db).start(base_topic='isolated ETF recheck', research_objective='paired ETF evidence')
        scope, proposal = p['round_id'], p['proposal']
        llm.remember_sources(case['sources'], scope)
        original = llm.source_packet(proposal, scope, original_only=True)
        wire = settings.get('review_citation_wire', True)
        if (source_spans(original)[0] if wire else original) != p['sources']:
            raise ValueError('first-review source packet drift')
        if replay is None:
            from .spider_service import SpiderSwarm
            spider = SpiderSwarm(retry_times=0)
            async def before_request(request):
                if len(http) >= limits['http_requests']:
                    raise RuntimeError('search transport budget exhausted')
                http.append({'method': request.method, 'host': request.url.host})
            spider.client.event_hooks['request'].append(before_request)

        async def acquire(queries):
            if replay is not None:
                receipt = load(replay / 'retrieval.json')
                if queries != receipt['queries']:
                    raise ValueError('query replay differs')
            else:
                result = await persist_supplement_queries(llm, spider, proposal, questions, queries,
                                                          round_id=local.id, db_service=db)
                from .etf_evidence_resolution import public_in_time
                deadline = (instant(case['captured_at']) + timedelta(seconds=limits['seconds'])).isoformat()
                receipt = {'queries': queries, 'sources': [r for r in result['sources'] if public_in_time(
                    r, case['captured_at'], deadline)], 'all_source_ids': [r['id'] for r in result['sources']]}
            seal(out / 'retrieval.json', receipt)
            return receipt['sources']

        questions = []
        async def supplement(requested):
            questions.extend(requested)
            if arm == 'candidate':
                return await resolve_etf_supplement(llm, questions, proposal=proposal, base_sources=case['sources'],
                    evidence_cutoff=case['captured_at'], decision_deadline=(instant(case['captured_at']) +
                    timedelta(seconds=limits['seconds'])).isoformat(), acquire=acquire)
            from ..run_discussion import targeted_evidence_queries
            queries = await targeted_evidence_queries(llm, proposal, questions)
            sources = await acquire(queries)
            return {'status': 'sources_persisted' if sources else 'no_dated_evidence', 'sources': sources}

        decision, audits, turns = await asyncio.wait_for(review_committee_decision(llm, proposal, p['research_committee'],
            p['discussion'], round_id=scope, execute_stage=execute_durable_committee_stage, supplement=supplement,
            learned_context=p['learned_context'], first_review_raw=case['first_review_raw'], resolution_mode=arm == 'candidate'),
            limits['seconds'])
        if not questions:
            raise ValueError('not a valid original request for evidence')
        failed = any('supplement_error' in turn or turn.get('targeted_evidence', {}).get('run_status') == 'failed' for turn in turns)
        return dict(status='failed' if failed or not decision['final_review']['schema_valid'] else 'completed',
            questions=questions, final_review=decision['final_review'], answer=decision.get('question_resolution'),
            evidence_gaps=decision.get('evidence_gaps', []),
            shown_sources=llm.source_packet(proposal, scope), turns=turns, audits=audits,
            usage={'research_calls': wires[0].calls, 'review_calls': wires[1].calls, 'http_attempts': len(http),
                   'estimated_usd': sum(load(out / (model.role + '.json'))['usage']['total_cost'] for model in wires
                                        if (out / (model.role + '.json')).exists())})
    finally:
        seal(out / 'transport.json', http)
        if spider:
            await spider.close()
        for model in wires:
            if model.client:
                await model.client.close()
        await db.close()
