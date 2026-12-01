"""Admission must wait for the reclaim pipeline instead of growing past budget."""
from __future__ import annotations

import asyncio
import json
from types import SimpleNamespace

import pytest

from sovereign_hall.services import storage_governor as sg
from sovereign_hall.services.storage_archive import ArchiveStore
from sovereign_hall.services.storage_governor import (
    StorageGovernor,
    storage_capacity_state,
    storage_pressure_message,
)


def _governor(tmp_path, monkeypatch, used):
    db_path = tmp_path / 'db.sqlite3'
    db_path.write_bytes(b'')
    governor = StorageGovernor(SimpleNamespace(db_path=str(db_path)), tmp_path / 'knowledge')
    governor.db_config = {'max_bundle_size_bytes': 1000, 'resume_write_ratio': .80}
    governor.wiki_config = {'max_size_bytes': 1000, 'resume_write_ratio': .80}
    governor.metabolism_config = {'stall_steps': 3}
    monkeypatch.setattr(sg, 'database_bundle_size', lambda _path: used['db'])

    async def knowledge_size(*, refresh):
        return 0
    monkeypatch.setattr(governor, '_knowledge_size', knowledge_size)
    return governor


def test_metabolism_health_transitions():
    governor = StorageGovernor.__new__(StorageGovernor)
    governor.metabolism_config = {'stall_steps': 2}
    governor.metabolism_health = {'state': 'idle', 'failures': 0, 'stalled_steps': 0,
                                  'error': None, 'since': None}
    assert governor.record_metabolism(progressed=False) == 'idle'
    assert governor.record_metabolism(progressed=False) == 'stalled'
    assert governor.record_metabolism(progressed=True) == 'progressing'
    assert governor.metabolism_health['stalled_steps'] == 0
    assert governor.record_metabolism(progressed=False, error='Archive capacity exceeded') == 'blocked'
    assert governor.metabolism_health['failures'] == 1
    assert governor._metabolism_blocks_admission()


@pytest.mark.asyncio
async def test_hold_engages_above_maintenance_when_blocked_and_releases_at_resume(tmp_path, monkeypatch):
    used = {'db': 850}
    governor = _governor(tmp_path, monkeypatch, used)

    # Above 80% but the pipeline is healthy: research is not held.
    governor.record_metabolism(progressed=True)
    snap = await governor.snapshot(refresh=True)
    assert not snap.metabolism_hold and snap.research_round_allowed

    # Pipeline blocked above maintenance watermark: hold research.
    governor.record_metabolism(progressed=False, error='Archive capacity exceeded')
    snap = await governor.snapshot(refresh=True)
    assert snap.metabolism_hold and not snap.research_round_allowed
    assert storage_capacity_state(snap, {}) == 'waiting_for_metabolism'
    assert '新陈代谢' in storage_pressure_message(snap, {})
    state = json.loads(governor.archive_state_path.read_text())
    assert state['metabolism_hold'] is True

    # A restart keeps the hold until capacity is actually reclaimed.
    reloaded = _governor(tmp_path, monkeypatch, used)
    assert reloaded._metabolism_hold is True

    # Progress alone does not release; dropping to the resume watermark does.
    governor.record_metabolism(progressed=True)
    snap = await governor.snapshot(refresh=True)
    assert snap.metabolism_hold
    used['db'] = 790
    snap = await governor.snapshot(refresh=True)
    assert not snap.metabolism_hold
    assert snap.research_round_allowed
    status = json.loads(governor.status_path.read_text())
    assert status['metabolism']['state'] == 'progressing'


@pytest.mark.asyncio
async def test_hold_never_engages_below_maintenance(tmp_path, monkeypatch):
    governor = _governor(tmp_path, monkeypatch, {'db': 700})
    governor.record_metabolism(progressed=False, error='boom')
    snap = await governor.snapshot(refresh=True)
    assert not snap.metabolism_hold and snap.research_round_allowed


@pytest.mark.asyncio
async def test_background_errors_back_off_and_log_once(tmp_path, monkeypatch, caplog):
    used = {'db': 850}
    governor = _governor(tmp_path, monkeypatch, used)
    governor.metabolism_config = {'background_max_backoff_seconds': 40}
    governor._recovery_targets = ['database']
    await governor.snapshot(refresh=True)
    calls = []
    delays = []

    async def failing_step():
        calls.append(1)
        raise RuntimeError('Archive capacity exceeded; hot evidence retained')
    monkeypatch.setattr(governor, '_database_compaction_step', failing_step)
    original_wait_for = asyncio.wait_for

    async def fake_wait_for(awaitable, timeout):
        delays.append(timeout)
        if len(delays) >= 6:
            governor._background_stop.set()
        awaitable.close()
        await asyncio.sleep(0)
    monkeypatch.setattr(sg.asyncio, 'wait_for', fake_wait_for)
    try:
        with caplog.at_level('WARNING'):
            await governor._background_loop()
    finally:
        monkeypatch.setattr(sg.asyncio, 'wait_for', original_wait_for)
    assert delays == [10, 20, 40, 40, 40, 40]
    assert governor.metabolism_health['state'] == 'blocked'
    tracebacks = [r for r in caplog.records if r.exc_info]
    assert len(tracebacks) == 1


@pytest.mark.asyncio
async def test_online_maintenance_keeps_archive_outcome(tmp_path, monkeypatch):
    governor = _governor(tmp_path, monkeypatch, {'db': 100})
    governor._last_archive_report = {'status': 'completed', 'error': 'Archive capacity exceeded'}
    assert governor.last_archive['error'] == 'Archive capacity exceeded'


def test_archive_usage_reports_live_ratio(tmp_path):
    store = ArchiveStore(tmp_path / 'a.sqlite3', 10 * 1024**2)
    assert store.usage()['ratio'] == 0
    store.put('note', 'k', {'text': 'x' * 1000})
    usage = store.usage()
    assert 0 < usage['ratio'] < 1 and usage['max_bytes'] == 10 * 1024**2


async def test_sleep_spends_idle_time_on_metabolism_then_sleeps_the_rest(monkeypatch):
    import asyncio
    from sovereign_hall.run_discussion import sleep_with_metabolism

    class Governor:
        budgets = []

        async def metabolize(self, *, budget_seconds, context):
            self.budgets.append((budget_seconds, context))
            raise RuntimeError('archive locked')  # failures never break the sleep

    slept = []

    async def sleep(seconds):
        slept.append(seconds)

    monkeypatch.setattr(asyncio, 'sleep', sleep)
    governor = Governor()
    await sleep_with_metabolism(governor, 600, context='empty_round_backoff')
    await sleep_with_metabolism(governor, 1, context='between_round_wait')
    assert governor.budgets == [(120.0, 'empty_round_backoff')]
    assert 599 < slept[0] <= 600 and slept[1] == 1


@pytest.mark.asyncio
async def test_sleep_metabolism_reserves_time_for_distillation(tmp_path, monkeypatch):
    governor = _governor(tmp_path, monkeypatch, {'db': 100})
    governor.metabolism_config = {'llm_profile': 'p', 'step_budget_seconds': 4}
    seen = {}

    async def due(_snap):
        return False

    async def distill(*, budget_seconds):
        seen['budget'] = budget_seconds
        return {'llm_calls': 2, 'fallback_digests': 0}
    monkeypatch.setattr(governor, '_metabolism_due', due)
    monkeypatch.setattr(governor, 'distill', distill)
    governor.configure_distiller(token_stats='stats', budget_ok=lambda: True)
    report = await governor.metabolize(budget_seconds=30, context='sleep')
    assert 25 < seen['budget'] <= 30 and report['distill']['llm_calls'] == 2
    assert governor._distiller_token_stats == 'stats'


@pytest.mark.asyncio
async def test_distill_without_profile_writes_deterministic_digests_only(tmp_path, monkeypatch):
    governor = _governor(tmp_path, monkeypatch, {'db': 100})
    governor.metabolism_config = {}
    assert governor._distiller_client() is None
    assert await governor.distill(budget_seconds=5) == {'llm_digests': 0, 'fallback_digests': 0, 'rejected': 0,
                                                       'qa': [], 'llm_calls': 0, 'insight_ops': {}}
    await governor.close()
