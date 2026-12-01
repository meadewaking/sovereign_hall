"""Price-free research decisions, independent private books, one execution clock."""
from __future__ import annotations

import asyncio
from datetime import datetime, timedelta

from ..domain.portfolio.execution_policy import approved_execution_target
from .etf_evidence_contract import digest, instant
from .paired_allocation import PairedAllocationEvaluation, ZONE
from .research_pair_store import load, seal


class ResearchForward(PairedAllocationEvaluation):
    experiment_prefix = 'independent_research_forward_'
    allocation_names = ('native_committee', 'single_researcher')
    hypothesis = 'Different research decisions change private net account returns under common execution'
    decision_node = 'independent research rulings and own account contexts; common execution policy'
    protocol_extension = {'scope': 'independent research decisions', 'engine_version': 'private_research_forward_v1',
                          'observation_rule': 'fresh input only, independent decisions, no retroactive fills'}

    async def capture_round(self, *args, **kwargs):
        raise ValueError('this experiment cannot accept shared committee rulings')

    async def observe(self, event, produce, *, timeout=300):
        async with self._lock:
            if not await self._ready():
                raise RuntimeError('forward experiment blocked; inspect original private receipts')
            key = digest(event['event_id'])
            path = self.directory / 'inputs' / (key + '.json')
            done = path.with_suffix('.complete.json')
            if done.exists():
                if load(path)['event_hash'] != digest(event):
                    raise ValueError('conflicting event replay')
                return load(done)
            now = datetime.now(ZONE)
            cutoff = instant(event['cutoff'])
            if not instant(self.started_at) <= cutoff <= now or now - cutoff > timedelta(seconds=120):
                raise ValueError('forward capture requires a fresh, post-registration event')
            deadline = now + timedelta(seconds=timeout)
            ticker = event['proposal']['ticker']
            review = await self._batch([ticker])
            views = {name: await sim.calculate_assets() for name, sim in self.books.items()}
            active = self.directory / 'active_input.json'
            marker = {'event_hash': digest(event), 'event': event, 'accounts': views,
                      'deadline': deadline.isoformat(), 'review_market': review.receipt}
            self._write(active, marker)
            reviews, prepared = await self._prepare_lifecycle()

            async def research(name, strategy):
                raw = dict(proposal=event['proposal'], documents=event['documents'], topic=event['topic'],
                           account=views[name], policy=self.policy, cutoff=event['cutoff'])
                try:
                    result = await asyncio.wait_for(produce(raw, strategy, self.directory / 'research' / key / name),
                                                    max(0, (deadline-datetime.now(ZONE)).total_seconds()))
                    if datetime.now(ZONE) > deadline:
                        return {'status': 'failed', 'error': 'late_ruling'}
                    return result
                except Exception as exc:
                    return {'status': 'failed', 'error': type(exc).__name__}

            strategies = {'control': 'committee', 'candidate': 'single', 'stress': 'single'}
            # Even the stress book sees its own portfolio; divergent account
            # histories cannot be overwritten by a common upstream verdict.
            results = dict(zip(strategies, await asyncio.gather(*(research(n, s) for n, s in strategies.items()))))
            for name, result in results.items():
                if result['status'] != 'completed' or not result['actions']:
                    continue
                if any(row['ticker'] == ticker and (row.get('execution') or {}).get('intent_id') for row in reviews[name]):
                    continue
                d, = result['actions']
                if d['ticker'] != ticker:
                    raise ValueError('producer ticker mismatch')
                target = approved_execution_target(d['target_position'], d['confidence']) if d['direction'] == 'long' else 0
                from ..run_discussion import investment_contract_terms, normalize_proposal_holding_period
                proposal = event['proposal']
                terms = investment_contract_terms({**proposal, 'direction': d['direction'],
                    'expected_days': normalize_proposal_holding_period(proposal, event['topic']),
                    'failure_conditions': d.get('invalid_if') or (d.get('final_review') or {}).get('invalid_if')})
                identity = await self.books[name].create_execution_intent(ticker=ticker, direction=d['direction'],
                    confidence=d['confidence'], target_position=target, reason=f'research:{key}:{name}',
                    idempotency_key=f'research:{key}:{name}', **terms)
                if not identity:
                    raise RuntimeError('private intent was not persisted')
                prepared[name].append(identity)
            # Recovery may only continue once all producers and price-free
            # intents are durable. Never repeat paid research on a restart.
            marker.update(phase='intents_persisted', producers=results, intents=prepared)
            self._write(active, marker)
            await self._queue_prepared(prepared)
            execution = await self._batch([ticker], execution=True)
            self._write_packet(path, {**marker, 'producers': results, 'intents': prepared, 'execution_market': execution.receipt})
            outcomes = await self._execute()
            seal(done, outcomes)
            active.unlink()
            await self._account_rewards()
            return outcomes

    async def _account_rewards(self):
        # Production-equivalent NAV (cash already includes all simulated fees).
        # Never substitute an old price for a missing controlled mark.
        views = {name: await sim.calculate_assets() for name, sim in self.books.items()}
        rewards = {name: view['total_assets'] / 10000 - 1 if view['valuation_complete'] else None
                   for name, view in views.items()}
        at = datetime.now(ZONE).isoformat()
        seal(self.directory / 'account_marks' / (digest(at) + '.json'),
             {'as_of': at, 'accounts': views, 'cumulative_net_return': rewards})
        await self._publish({**self.last_status, 'last_valuation_at': at, 'cumulative_net_return': rewards,
                             'engine_version': 'private_research_forward_v1'})

    async def tick(self):
        status = await super().tick()
        if not (self.directory / 'blocked.json').exists():
            await self._account_rewards()
            return self.last_status
        return status

    async def recover(self):
        """Resume a sealed input after a crash; always request a NEW market batch."""
        async with self._lock:
            self._check_frozen()
            active = self.directory / 'active_input.json'
            if not active.exists() or (self.directory / 'active_tick.json').exists():
                raise RuntimeError('no recoverable input, or interrupted maintenance')
            marker = load(active)
            if marker.get('phase') != 'intents_persisted' or digest(marker['event']) != marker['event_hash']:
                raise RuntimeError('not all arms sealed; keep blocked for inspection')
            blocked = self.directory / 'blocked.json'
            if blocked.exists() and load(blocked).get('reason') not in {
                    'interrupted_common_input_batch', 'interrupted_forward_operation'}:
                raise RuntimeError('independent execution fault requires inspection')
            key = digest(marker['event']['event_id'])
            path = self.directory / 'inputs' / (key + '.json')
            done = path.with_suffix('.complete.json')
            if not done.exists():
                await self._queue_prepared(marker['intents'])  # deduplicated by intent_id
                execution = await self._batch([marker['event']['proposal']['ticker']], execution=True)
                packet = load(path) if path.exists() else dict(marker)
                packet.setdefault('recovery_markets', []).append(execution.receipt)
                self._write_packet(path, packet)
                seal(done, await self._execute())
            active.unlink()
            blocked.unlink(missing_ok=True)
            await self._publish({'evaluation_status':'observation_only','recovered_event':key})
            return load(done)

    async def _evaluate_saved_sessions(self):
        # The allocation evaluator uses a different decision node and promotion
        # criteria. Publish descriptive account outcomes only for this window.
        sessions = sorted((self.directory / 'sessions').glob('*.json'))
        latest = load(sessions[-1])
        await self._publish(dict(evaluation_status='observation_only', sessions=len(sessions),
            last_usable_session=latest['session'], accounts=latest['accounts'],
            candidate_minus_control_net_return=latest['candidate_minus_control_net_return'],
            candidate_minus_benchmark_net_return=latest['candidate_minus_benchmark_net_return']))
