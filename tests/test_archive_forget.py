"""Bounded archive metabolism: forget, refcounts, tombstones, space reuse."""
from __future__ import annotations

import json
import sqlite3
from collections import Counter

import aiosqlite
import pytest

from sovereign_hall.services.storage_archive import (
    ArchiveForgotten,
    ArchiveStore,
    _record_digests,
    content_hash,
    hydrate_payload,
)


def _round(rid, turns, shared_doc='shared evidence'):
    return {'round': {'id': rid, 'status': 'completed'},
            'committee_turns': [{'id': f'{rid}-{i}', 'raw_output': text} for i, text in enumerate(turns)],
            'documents': [{'id': 'doc', 'content': shared_doc}]}


def _true_refs(path):
    conn = sqlite3.connect(path)
    try:
        counts = Counter()
        for root, fmt in conn.execute('SELECT root_hash,format FROM cas_records'):
            counts.update(_record_digests(conn, root, fmt))
        return counts, {r[0] for r in conn.execute('SELECT digest FROM archive_blobs')}
    finally:
        conn.close()


def _stored_refs(path):
    conn = sqlite3.connect(path)
    try:
        return Counter({d: n for d, n in conn.execute('SELECT digest,refs FROM blob_refs') if n > 0})
    finally:
        conn.close()


def test_forget_releases_only_exclusive_blobs(tmp_path):
    store = ArchiveStore(tmp_path / 'a.sqlite3', 64 * 1024**2)
    a = store.put('round', 'r1', _round('r1', ['alpha ' * 400, 'beta ' * 400]))
    b = store.put('round', 'r2', _round('r2', ['gamma ' * 400]))
    assert store.backfill_refs(budget_seconds=5)['complete']
    expected, _ = _true_refs(store.path)
    assert _stored_refs(store.path) == expected

    report = store.forget([('round', 'r1', a['revision'])], reason='low_value')
    assert report['forgotten'] == 1
    with pytest.raises(ArchiveForgotten) as info:
        ArchiveStore.read(a)
    assert info.value.reason == 'low_value'
    swept = store.sweep(budget_seconds=5)
    assert swept['ready'] and swept['blobs_deleted'] >= 3  # root, two turns
    # The shared document blob and the other round survive intact.
    assert ArchiveStore.read(b) == _round('r2', ['gamma ' * 400])
    expected, blobs = _true_refs(store.path)
    assert set(expected) == blobs and _stored_refs(store.path) == expected


def test_refcounts_stay_exact_across_interleaved_backfill(tmp_path):
    store = ArchiveStore(tmp_path / 'a.sqlite3', 64 * 1024**2)
    locs = [store.put('round', f'r{i}', _round(f'r{i}', [f'turn {i} ' * 300, 'common ' * 300]))
            for i in range(6)]
    # One batch only: r0 counted, r1..r5 still pending in the backfill window.
    first = store.backfill_refs(budget_seconds=0, batch=1)
    assert not first['complete'] and first['records_counted'] == 1
    late = store.put('round', 'late', _round('late', ['common ' * 300]))  # beyond boundary
    store.forget([('round', 'r0', locs[0]['revision']),   # counted -> decrement
                  ('round', 'r3', locs[3]['revision'])],  # uncounted -> no decrement
                 reason='test')
    assert store.sweep()['ready'] is False  # never sweep with partial refcounts
    while not store.backfill_refs(budget_seconds=5)['complete']:
        pass
    expected, _ = _true_refs(store.path)
    assert _stored_refs(store.path) == expected
    store.sweep(budget_seconds=5)
    expected, blobs = _true_refs(store.path)
    assert set(expected) == blobs
    for index in (1, 2, 4, 5):
        assert ArchiveStore.read(locs[index])['round']['id'] == f'r{index}'
    assert ArchiveStore.read(late)['round']['id'] == 'late'


def test_reput_of_forgotten_content_revives_it(tmp_path):
    store = ArchiveStore(tmp_path / 'a.sqlite3', 64 * 1024**2)
    store.backfill_refs()
    value = _round('r1', ['alpha ' * 400])
    loc = store.put('round', 'r1', value)
    store.forget([('round', 'r1', loc['revision'])], reason='test')
    store.sweep()
    again = store.put('round', 'r1', value)
    assert again['revision'] == loc['revision'] and ArchiveStore.read(again) == value
    expected, blobs = _true_refs(store.path)
    assert _stored_refs(store.path) == expected and set(expected) == blobs


def test_forgotten_space_is_reused_within_fixed_budget(tmp_path):
    import os
    store = ArchiveStore(tmp_path / 'a.sqlite3', 3 * 1024**2)
    store.backfill_refs()
    locs = []
    with pytest.raises(RuntimeError, match='capacity exceeded'):
        for i in range(200):
            locs.append(store.put('note', f'n{i}', {'text': os.urandom(120_000).hex()[:200_000]}))
    store.forget([('note', l['key'], l['revision']) for l in locs[:len(locs)//2]], reason='low_value')
    store.sweep(budget_seconds=5, vacuum_pages=0)
    assert store.usage()['ratio'] < .75
    store.put('note', 'after', {'text': os.urandom(120_000).hex()[:200_000]})


def test_batch_member_reads_follow_compaction_and_member_tombstones(tmp_path):
    store = ArchiveStore(tmp_path / 'a.sqlite3', 64 * 1024**2)
    store.backfill_refs()
    members = {'committee_turn:1': {'id': 1, 'raw_output': 'keep ' * 300},
               'committee_turn:2': {'id': 2, 'raw_output': 'drop ' * 300}}
    old = store.put('payload_batch', content_hash(members), {'members': members})
    keep = {**old, 'member': 'committee_turn:1', 'member_hash': content_hash(members['committee_turn:1'])}
    drop = {**old, 'member': 'committee_turn:2', 'member_hash': content_hash(members['committee_turn:2'])}
    survivors = {'committee_turn:1': members['committee_turn:1']}
    new = store.put('payload_batch', content_hash(survivors), {'members': survivors})
    store.forget([('payload_member', 'committee_turn:2', drop['member_hash'])], reason='low_value')
    store.forget([('payload_batch', old['key'], old['revision'])], reason='compacted',
                 replaced_by={'kind': 'payload_batch', 'key': new['key'], 'revision': new['revision']})
    assert ArchiveStore.read(keep) == members['committee_turn:1']
    with pytest.raises(ArchiveForgotten):
        ArchiveStore.read(drop)
    with pytest.raises(ArchiveForgotten):
        ArchiveStore.read(old)  # whole-record reads never silently substitute


@pytest.mark.asyncio
async def test_hydrate_leaves_forgotten_payload_empty(tmp_path):
    store = ArchiveStore(tmp_path / 'a.sqlite3', 64 * 1024**2)
    loc = store.put('committee_turn', '7', {'id': 7, 'raw_output': 'x' * 3000})
    store.forget([('committee_turn', '7', loc['revision'])], reason='low_value')
    async with aiosqlite.connect(tmp_path / 'hot.db') as conn:
        await conn.execute('CREATE TABLE archived_payloads(kind,record_id,locator_json,hot_evicted)')
        await conn.execute('INSERT INTO archived_payloads VALUES (?,?,?,1)',
                           ('committee_turn', '7', json.dumps(loc)))
        row = await hydrate_payload(conn, 'committee_turn', {'id': 7, 'raw_output': ''}, 'raw_output')
    assert row == {'id': 7, 'raw_output': ''}


def test_superseded_candidates_keep_latest_protected_and_daily(tmp_path):
    store = ArchiveStore(tmp_path / 'a.sqlite3', 64 * 1024**2)
    revs = []
    for day, n in (('2026-11-01', 0), ('2026-11-01', 1), ('2026-11-01', 2), ('2026-11-02', 3), ('2026-11-03', 4)):
        revs.append(store.put('memory_unit', 'semantic:k', {
            'layer': 'semantic', 'key': 'k', 'topic': 't', 'available_at': f'{day}T0{n}:00:00+00:00',
            'value': {'text': f'v{n}'}}))
    store.put('memory_unit', 'semantic:solo', {'layer': 'semantic', 'key': 'solo', 'topic': 't',
                                               'available_at': '2026-11-01T00:00:00+00:00', 'value': {}})
    picked = store.superseded_candidates({revs[0]['revision']}, keep_per_day=1)
    # Latest (v4) and latest-of-day v3/v2 kept, v0 protected; only v1 goes.
    assert picked == [('memory_unit', 'semantic:k', revs[1]['revision'])]
    assert store.superseded_candidates(set(), keep_per_day=0) == [
        ('memory_unit', 'semantic:k', revs[i]['revision']) for i in (3, 2, 1, 0)]
    assert revs[0]['revision'] not in store.referenced_revisions()
