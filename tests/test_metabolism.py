"""Capacity-driven metabolism: value order, frozen/protected safety, observe mode."""
from __future__ import annotations

import hashlib
import json
import sqlite3
import sys
import time
from datetime import datetime, timedelta, timezone

import pytest

from sovereign_hall.services.metabolism import (
    MetabolismWorker,
    compact_event_payload,
    document_fingerprint_seen,
)
from sovereign_hall.services.storage_archive import ArchiveForgotten, ArchiveStore, content_hash

FROZEN = ('execution_intents', 'report_conclusions', 'price_predictions', 'committee_meetings')
OLD = (datetime.now(timezone.utc) - timedelta(days=60)).strftime('%Y-%m-%dT%H:%M:%S')
OLD_DOC = (datetime.now(timezone.utc) - timedelta(days=60)).strftime('%Y-%m-%d %H:%M:%S')
NEW_DOC = datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S')


def _rid(name):
    return 'round_' + hashlib.md5(name.encode()).hexdigest()


def _hot_db(path):
    conn = sqlite3.connect(path)
    conn.executescript('''
    CREATE TABLE research_rounds(id TEXT PRIMARY KEY, base_topic TEXT, research_objective TEXT,
        status TEXT, current_stage TEXT, started_at TEXT, updated_at TEXT, completed_at TEXT);
    CREATE TABLE round_events(id INTEGER PRIMARY KEY AUTOINCREMENT, round_id TEXT, sequence INTEGER,
        event_type TEXT, payload_json TEXT, created_at TEXT, UNIQUE(round_id, sequence));
    CREATE TABLE meetings(id TEXT PRIMARY KEY, proposal_id TEXT, ticker TEXT, decision TEXT,
        discussion TEXT, vote_details TEXT, action_items TEXT, created_at TEXT, round_id TEXT);
    CREATE TABLE reflection_summary(id INTEGER PRIMARY KEY AUTOINCREMENT, question TEXT,
        previous_conclusions TEXT, lessons_learned TEXT, created_at TEXT, round_id TEXT);
    CREATE TABLE price_predictions(id TEXT PRIMARY KEY, round_id TEXT, status TEXT, result TEXT);
    CREATE TABLE execution_intents(id TEXT PRIMARY KEY, round_id TEXT, status TEXT, executed_at TEXT);
    CREATE TABLE report_conclusions(id INTEGER PRIMARY KEY, round_id TEXT, conclusion TEXT);
    CREATE TABLE committee_meetings(id TEXT PRIMARY KEY, round_id TEXT, outcome_code TEXT);
    CREATE TABLE committee_turns(id INTEGER PRIMARY KEY, meeting_id TEXT, raw_output TEXT);
    CREATE TABLE documents(id TEXT PRIMARY KEY, url TEXT, title TEXT, content TEXT,
        content_hash TEXT, round_id TEXT, created_at TEXT);
    CREATE TABLE lineage_document_id(k INTEGER PRIMARY KEY, value TEXT NOT NULL UNIQUE);
    CREATE TABLE archived_payloads(kind TEXT NOT NULL, record_id TEXT NOT NULL, locator_json TEXT NOT NULL,
        hot_evicted INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(kind, record_id));
    CREATE TABLE research_memories(round_id TEXT NOT NULL, source_hash TEXT NOT NULL, topic TEXT NOT NULL,
        available_at TEXT NOT NULL, completed_at TEXT NOT NULL, status TEXT NOT NULL,
        memory_json TEXT NOT NULL, PRIMARY KEY(round_id, source_hash));
    ''')
    return conn


def _add_round(conn, name, *, events=True, completed=OLD, status='completed'):
    rid = _rid(name)
    conn.execute('INSERT INTO research_rounds VALUES (?,?,?,?,?,?,?,?)',
                 (rid, name, 'objective', status, 'done', completed, completed, completed))
    if events:
        payload = {'round_id': rid, 'count': 3,
                   'sources': [{'id': f'{name}-{i}', 'text': 'evidence ' * 200} for i in range(6)],
                   'note': 'see doc_0123456789ab ' + 'x' * 400}
        conn.execute('INSERT INTO round_events(round_id,sequence,event_type,payload_json,created_at) '
                     'VALUES (?,?,?,?,?)', (rid, 1, 'EvidenceTimeContextPrepared', json.dumps(payload), completed))
        conn.execute('INSERT INTO round_events(round_id,sequence,event_type,payload_json,created_at) '
                     'VALUES (?,?,?,?,?)', (rid, 2, 'SimulatedFillCreated',
                                            json.dumps({'fill': 'y' * 4000}), completed))
        conn.execute('INSERT INTO meetings VALUES (?,?,?,?,?,?,?,?,?)',
                     (f'm-{name}', None, 'AAA', 'buy', 'debate ' * 400, '{"votes":[1,2]}', None, completed, rid))
        conn.execute('INSERT INTO reflection_summary(question,previous_conclusions,lessons_learned,created_at,'
                     'round_id) VALUES (?,?,?,?,?)',
                     ('q', '【历史结论 1】(时间: 2026-09-01)\n' + 'old conclusion ' * 200, '', completed, rid))
    conn.execute('INSERT INTO report_conclusions(round_id,conclusion) VALUES (?,?)', (rid, f'final {name}'))
    conn.execute('INSERT INTO committee_meetings VALUES (?,?,?)', (f'cm-{name}', rid, 'committee_cancelled'))
    return rid


def _dump(path, tables):
    conn = sqlite3.connect(path)
    try:
        return {t: conn.execute(f'SELECT * FROM {t} ORDER BY rowid').fetchall() for t in tables}
    finally:
        conn.close()


def _worker(tmp_path, **config):
    archive = ArchiveStore(tmp_path / 'archive.sqlite3', 64 * 1024**2)
    return MetabolismWorker(tmp_path / 'hot.db', archive, {'mode': 'enforce', **config}), archive


def test_event_skeleton_keeps_scalars_ids_hash_and_references():
    raw = json.dumps({'prediction_id': 'p1', 'result': 'correct', 'bars': [[i, i * 1.5] for i in range(400)],
                      'docs': [{'id': 'd1', 'body': 'z' * 600}],
                      'text': 'cites doc_00112233aabb and round_' + 'a' * 32 + ' ' + 'w' * 500})
    out = json.loads(compact_event_payload(raw, at='t'))
    assert out['prediction_id'] == 'p1' and out['result'] == 'correct'
    assert out['bars']['_items'] == 400 and out['docs']['ids'] == ['d1']
    assert out['_compacted']['sha256'] == hashlib.sha256(raw.encode()).hexdigest()
    assert out['_refs'] == ['doc_00112233aabb', 'round_' + 'a' * 32]
    assert compact_event_payload(json.dumps(out), at='t') is None  # idempotent
    assert compact_event_payload(json.dumps({'a': 1}), at='t') is None  # not worth it


def test_observe_mode_only_plans(tmp_path):
    conn = _hot_db(tmp_path / 'hot.db')
    _add_round(conn, 'a')
    _add_round(conn, 'b')
    conn.execute('INSERT INTO documents VALUES (?,?,?,?,?,?,?)',
                 ('doc_aaaaaaaaaaaa', 'http://x/1', 't', 'c' * 500, 'h1', None, OLD_DOC))
    conn.commit()
    conn.close()
    tables = ('round_events', 'meetings', 'reflection_summary', 'documents') + FROZEN
    before = _dump(tmp_path / 'hot.db', tables)
    worker, _ = _worker(tmp_path, mode='observe')
    for _ in range(3):
        report = worker.step(db_ratio=.85, budget_seconds=5)
        assert report['progressed'] is False
    assert _dump(tmp_path / 'hot.db', tables) == before
    conn = sqlite3.connect(tmp_path / 'hot.db')
    ledger = dict(conn.execute("SELECT rule||':'||record_id,status FROM forget_ledger"))
    assert set(ledger.values()) == {'planned'}
    assert {f'hot_round:{_rid("a")}', f'hot_round:{_rid("b")}'} <= set(ledger)
    docs = conn.execute("SELECT detail FROM forget_ledger WHERE rule='documents_unlinked'").fetchone()
    assert json.loads(docs[0]) == {'documents': 1}


def test_enforce_compacts_lowest_value_first_and_never_touches_frozen_or_protected(tmp_path):
    conn = _hot_db(tmp_path / 'hot.db')
    low = _add_round(conn, 'low')
    high = _add_round(conn, 'high')
    guarded = _add_round(conn, 'guarded')
    conn.execute("INSERT INTO price_predictions VALUES ('p-high',?,'validated','correct')", (high,))
    conn.execute("INSERT INTO price_predictions VALUES ('p-guard',?,'pending',NULL)", (guarded,))
    conn.execute("INSERT INTO execution_intents VALUES ('i-low',?,'rejected',NULL)", (low,))
    conn.commit()
    conn.close()
    frozen_before = _dump(tmp_path / 'hot.db', FROZEN)
    worker, _ = _worker(tmp_path, hot_rounds_per_step=1)
    first = worker.step(db_ratio=.85, budget_seconds=5)
    assert first['progressed'] and first['rules']['hot_rounds']['rounds'] == 1
    values = dict(sqlite3.connect(tmp_path / 'hot.db').execute('SELECT round_id,value FROM round_value'))
    assert values[high] > values[low]
    conn = sqlite3.connect(tmp_path / 'hot.db')
    compacted = {r for (r,) in conn.execute(
        "SELECT round_id FROM round_events WHERE payload_json LIKE '%_compacted%'")}
    assert compacted == {low}
    for _ in range(3):
        worker.step(db_ratio=.85, budget_seconds=5)
    events = {(r, t): json.loads(p) for r, t, p in conn.execute(
        'SELECT round_id,event_type,payload_json FROM round_events')}
    assert '_compacted' in events[(high, 'EvidenceTimeContextPrepared')]
    assert events[(low, 'EvidenceTimeContextPrepared')]['_refs'] == ['doc_0123456789ab']
    # Guarded round (pending prediction) and execution events stay raw.
    assert '_compacted' not in events[(guarded, 'EvidenceTimeContextPrepared')]
    assert all('_compacted' not in v for (r, t), v in events.items() if t == 'SimulatedFillCreated')
    meetings = dict(conn.execute('SELECT round_id,discussion FROM meetings'))
    assert meetings[low].startswith('[metabolized sha256=') and meetings[guarded].startswith('debate')
    assert conn.execute('SELECT vote_details FROM meetings WHERE round_id=?', (low,)).fetchone()[0] \
        == '{"votes":[1,2]}'
    reflection = conn.execute('SELECT previous_conclusions FROM reflection_summary WHERE round_id=?',
                              (low,)).fetchone()[0]
    assert reflection.startswith('【历史结论 1】(时间: 2026-09-01)\n[metabolized')
    assert conn.execute("SELECT status FROM forget_ledger WHERE rule='hot_round_protected' AND record_id=?",
                        (guarded,)).fetchone() == ('protected',)
    assert _dump(tmp_path / 'hot.db', FROZEN) == frozen_before


def test_unlinked_documents_are_deleted_with_fingerprints(tmp_path):
    conn = _hot_db(tmp_path / 'hot.db')
    rid = _add_round(conn, 'r')  # its event JSON references doc_0123456789ab
    docs = [('doc_aaaaaaaaaaaa', 'http://x/gone', None, OLD_DOC),        # deleted
            ('doc_0123456789ab', 'http://x/json-ref', None, OLD_DOC),    # JSON reference
            ('doc_bbbbbbbbbbbb', 'http://x/linked', None, OLD_DOC),      # lineage link
            ('doc_cccccccccccc', 'http://x/round', rid, OLD_DOC),        # round lineage
            ('doc_dddddddddddd', 'http://x/recent', None, NEW_DOC),      # too recent
            ('fund_profile_1_ab', 'http://x/fund', None, OLD_DOC)]       # unknown id shape
    for doc_id, url, round_id, created in docs:
        conn.execute('INSERT INTO documents VALUES (?,?,?,?,?,?,?)',
                     (doc_id, url, 't', 'body ' * 100, 'hash-' + doc_id, round_id, created))
    conn.execute("INSERT INTO lineage_document_id(value) VALUES ('doc_bbbbbbbbbbbb')")
    conn.commit()
    conn.close()
    worker, _ = _worker(tmp_path)
    report = worker.step(db_ratio=.85, budget_seconds=5)
    assert report['rules']['documents']['documents'] == 1
    conn = sqlite3.connect(tmp_path / 'hot.db')
    left = {r[0] for r in conn.execute('SELECT id FROM documents')}
    assert left == {d[0] for d in docs} - {'doc_aaaaaaaaaaaa'}
    assert document_fingerprint_seen(conn, 'http://x/gone', None)
    assert document_fingerprint_seen(conn, None, 'hash-doc_aaaaaaaaaaaa')
    assert not document_fingerprint_seen(conn, 'http://x/new', 'other')


async def test_forgotten_unlinked_documents_are_not_reingested(tmp_path):
    from sovereign_hall.core import Document
    from sovereign_hall.services.database import DatabaseService
    from sovereign_hall.services.metabolism import ensure_schema, fingerprints

    db = DatabaseService(str(tmp_path / 'hot.db'))
    await db._init_db()
    try:
        url = 'https://example.test/forgotten'
        raw = sqlite3.connect(tmp_path / 'hot.db')
        ensure_schema(raw)
        raw.executemany('INSERT INTO document_fingerprints VALUES (?,?)',
                        [(f, NEW_DOC) for f in fingerprints(url, None)])
        raw.commit()
        raw.close()

        def doc(i, link):
            return Document(id=f'doc-{i}', title=f'Snippet {i}', source='fixture', url=link,
                            content=f'Low value search snippet number {i} with enough words to store.')
        assert await db.add_document(doc(1, url)) is False
        assert await db.add_documents_batch([doc(2, url), doc(3, 'https://example.test/new')]) == 1
        async with db._connection.execute('SELECT id FROM documents') as cursor:
            assert [r[0] for r in await cursor.fetchall()] == ['doc-3']
    finally:
        await db.close()


def test_cold_round_forgetting_and_lsm_batch_compaction(tmp_path):
    conn = _hot_db(tmp_path / 'hot.db')
    low = _add_round(conn, 'low', events=False)
    keep = _add_round(conn, 'keep', events=False)
    conn.execute("INSERT INTO price_predictions VALUES ('p-keep',?,'pending',NULL)", (keep,))
    worker, archive = _worker(tmp_path, archive_target_ratio=0)
    members = {}
    for turn_id, meeting, rid in ((1, 'cm-low', low), (2, 'cm-low', low), (3, 'cm-keep', keep)):
        conn.execute('INSERT INTO committee_turns VALUES (?,?,?)', (turn_id, meeting, ''))
        members[f'committee_turn:{turn_id}'] = {'id': turn_id, 'meeting_id': meeting,
                                                'raw_output': f'turn {turn_id} ' * 300}
    batch = archive.put('payload_batch', content_hash(members), {'members': members})
    for name, row in members.items():
        conn.execute('INSERT INTO archived_payloads VALUES (?,?,?,1)',
                     ('committee_turn', name.split(':')[1],
                      json.dumps({**batch, 'member': name, 'member_hash': content_hash(row)})))
    rounds = {rid: archive.put('round', rid, {'round': {'id': rid}, 'text': 'raw ' * 500}) for rid in (low, keep)}
    for rid in (low, keep):
        conn.execute("INSERT INTO research_memories VALUES (?,?,?,?,?,?,?)",
                     (rid, 'h', 't', OLD, OLD, 'completed', json.dumps({'round_id': rid})))
    conn.commit()
    conn.close()
    for _ in range(3):
        worker.step(db_ratio=.10, budget_seconds=5)
    with pytest.raises(ArchiveForgotten):
        ArchiveStore.read(rounds[low])
    assert ArchiveStore.read(rounds[keep])['round']['id'] == keep
    with pytest.raises(ArchiveForgotten):
        ArchiveStore.read(batch)
    conn = sqlite3.connect(tmp_path / 'hot.db')
    locators = {rid: json.loads(text) for rid, text in conn.execute(
        "SELECT record_id,locator_json FROM archived_payloads")}
    assert locators['3']['revision'] != batch['revision']
    assert ArchiveStore.read(locators['3'])['raw_output'] == 'turn 3 ' * 300
    for turn in ('1', '2'):
        with pytest.raises(ArchiveForgotten):
            ArchiveStore.read(locators[turn])
    statuses = dict(conn.execute("SELECT rule,status FROM forget_ledger WHERE round_id=?", (keep,)))
    assert statuses == {'cold_round_protected': 'protected'}


def test_superseded_always_progresses_and_rechecks_live_references(tmp_path, monkeypatch):
    from sovereign_hall.services.metabolism import ensure_schema
    conn = _hot_db(tmp_path / 'hot.db')
    ensure_schema(conn)
    worker, archive = _worker(tmp_path, revision_keep_per_day=0, superseded_batch=1)
    revs = [archive.put('memory_unit', 'semantic:k', {
        'layer': 'semantic', 'key': 'k', 'topic': 't', 'available_at': f'2026-11-0{n + 1}T00:00:00+00:00',
        'value': {'text': f'v{n}'}}) for n in range(5)]
    assert archive.backfill_refs(budget_seconds=5)['complete']
    key = lambda n: ('memory_unit', 'semantic:k', revs[n]['revision'])

    # A tiny step budget still forgets one bounded batch, then backs off.
    report = worker.step(db_ratio=.1, budget_seconds=.01)
    if 'superseded' not in report['rules']:  # archive below target: run the rule directly
        assert worker.rule_superseded(conn)['revisions'] == 1
    assert archive.tombstoned([key(3)])
    assert worker.rule_superseded(conn) == {'revisions': 0, 'raw_bytes': 0, 'deferred': True}

    # References published after candidates were chosen: hot (v0) and archived (v1).
    worker._superseded_due = 0
    worker.config['superseded_batch'] = 10
    real = archive.superseded_candidates

    def then_publish(*args, **kwargs):
        picked = real(*args, **kwargs)
        assert {i[2] for i in picked} == {revs[n]['revision'] for n in (0, 1, 2)}
        other = sqlite3.connect(tmp_path / 'hot.db')
        other.execute('INSERT INTO archived_payloads VALUES (?,?,?,0)', ('memory_unit', 'x', json.dumps(revs[0])))
        other.commit()
        other.close()
        archive.put('memory_unit', 'semantic:other', {
            'layer': 'semantic', 'key': 'other', 'topic': 't', 'available_at': '2026-11-09T00:00:00+00:00',
            'value': {}, 'source': {'memory': {'kind': 'memory_unit', 'revision': revs[1]['revision']}}})
        return picked

    monkeypatch.setattr(archive, 'superseded_candidates', then_publish)
    second = worker.rule_superseded(conn)
    assert (second['revisions'], second['guarded']) == (1, 2)
    assert archive.tombstoned([key(n) for n in range(5)]) == {key(2), key(3)}
    for n in (0, 1, 4):
        assert ArchiveStore.read(revs[n])['value'] == {'text': f'v{n}'}

    # Once the hot reference is released, the next due pass reclaims it.
    monkeypatch.setattr(archive, 'superseded_candidates', real)
    conn.execute('DELETE FROM archived_payloads')
    conn.commit()
    worker._superseded_due = 0
    assert worker.rule_superseded(conn)['revisions'] == 1
    assert archive.tombstoned([key(0)]) and not archive.tombstoned([key(1), key(4)])
    conn.close()


def _linked_docs(tmp_path):
    """low+low2: old digested rounds; nomem has no digest, high/pend/fresh are kept."""
    conn = _hot_db(tmp_path / 'hot.db')
    conn.executescript('''
    ALTER TABLE documents ADD COLUMN crawled_at TEXT;
    CREATE TABLE lineage_round_id(k INTEGER PRIMARY KEY, value TEXT NOT NULL UNIQUE);
    CREATE TABLE lineage_edges(round_id INTEGER, document_id INTEGER, usage INTEGER, linked_at INTEGER,
        PRIMARY KEY(round_id,document_id,usage)) WITHOUT ROWID;
    CREATE TABLE storage_pins(kind TEXT, record_id TEXT, reason TEXT);
    CREATE TABLE experiment_events(id INTEGER PRIMARY KEY, body_json TEXT);
    ''')
    rounds = {n: _add_round(conn, n, events=False) for n in ('low', 'low2', 'nomem', 'high', 'pend')}
    rounds['fresh'] = _add_round(conn, 'fresh', events=False,
                                 completed=datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%S'))
    conn.execute("INSERT INTO price_predictions VALUES ('p1',?,'validated','correct')", (rounds['high'],))
    conn.execute("INSERT INTO price_predictions VALUES ('p2',?,'pending',NULL)", (rounds['pend'],))
    for name, rid in rounds.items():
        conn.execute('INSERT INTO lineage_round_id(value) VALUES (?)', (rid,))
        if name != 'nomem':
            conn.execute('INSERT INTO research_memories VALUES (?,?,?,?,?,?,?)',
                         (rid, 'h', 't', OLD, OLD, 'completed', '{}'))
    docs = {}

    def add(name, *links, created=OLD_DOC, crawled=OLD_DOC, own=None):
        docs[name] = doc_id = 'doc_' + hashlib.md5(name.encode()).hexdigest()[:12]
        conn.execute('INSERT INTO documents(id,url,title,content,content_hash,round_id,created_at,crawled_at) '
                     'VALUES (?,?,?,?,?,?,?,?)', (doc_id, f'http://x/{name}', name, f'body {name} ' * 50,
                                                  'hash-' + name, rounds[own] if own else None, created, crawled))
        k = conn.execute('INSERT INTO lineage_document_id(value) VALUES (?)', (doc_id,)).lastrowid
        for link in links:
            conn.execute('INSERT INTO lineage_edges SELECT k,?,1,1 FROM lineage_round_id WHERE value=?',
                         (k, rounds[link]))

    add('one', 'low')
    add('shared', 'low', 'low2')
    for other in ('nomem', 'high', 'pend', 'fresh'):
        add('with-' + other, 'low', other)
    add('own-high', 'low', own='high')
    add('recrawled', 'low', crawled=NEW_DOC)
    add('wiki-id', 'low')
    add('wiki-url', 'low')
    add('pinned', 'low')
    add('evidence', 'low')
    add('late', 'low')
    conn.execute("INSERT INTO storage_pins VALUES ('document',?,'')", (docs['pinned'],))
    conn.execute('INSERT INTO experiment_events(body_json) VALUES (?)', (json.dumps({'d': docs['evidence']}),))
    sources = tmp_path / 'knowledge' / 'wiki' / 'sources'
    sources.mkdir(parents=True)
    (sources / 'a.md').write_text(f'---\nsource_id: {docs["wiki-id"]}\n---\nx')
    (sources / 'b.md').write_text('---\nurl: http://x/wiki-url\n---\nx')
    conn.commit()
    return conn, rounds, docs


def _cleared(tmp_path, docs):
    conn = sqlite3.connect(tmp_path / 'hot.db')
    try:
        empty = {r[0] for r in conn.execute("SELECT id FROM documents WHERE content=''")}
    finally:
        conn.close()
    return {name for name, doc_id in docs.items() if doc_id in empty}


def _run_bodies(worker, tmp_path, budget=5.0, factory=sqlite3.Connection):
    conn = sqlite3.connect(tmp_path / 'hot.db', factory=factory)
    try:
        from sovereign_hall.services.metabolism import ensure_schema
        ensure_schema(conn)
        assert worker.scan(conn, float('inf'))
        return worker.rule_document_bodies(conn, worker.refresh_values(conn), time.monotonic() + budget,
                                           scan_complete=True)
    finally:
        conn.close()


def test_document_bodies_cleared_only_when_every_link_is_low_value_and_digested(tmp_path):
    conn, rounds, docs = _linked_docs(tmp_path)
    query = 'SELECT id,url,title,content_hash,round_id,created_at,crawled_at FROM documents ORDER BY id'
    before, edges = conn.execute(query).fetchall(), conn.execute('SELECT * FROM lineage_edges').fetchall()
    frozen = _dump(tmp_path / 'hot.db', FROZEN)
    archive = ArchiveStore(tmp_path / 'archive.sqlite3', 64 * 1024**2)

    def worker(mode, **config):
        return MetabolismWorker(tmp_path / 'hot.db', archive, {'mode': mode, **config},
                                wiki_root=tmp_path / 'knowledge')
    planned = _run_bodies(worker('observe'), tmp_path)
    assert planned['documents'] == 3 and _cleared(tmp_path, docs) == set()

    # One round per step and no time left: still progresses; shared waits for both.
    enforce = worker('enforce', document_body_rounds_per_step=1)
    _run_bodies(enforce, tmp_path, budget=-1)
    assert 'shared' not in _cleared(tmp_path, docs)
    for _ in range(6):
        _run_bodies(enforce, tmp_path, budget=-1)
    assert _cleared(tmp_path, docs) == {'one', 'shared', 'late'}
    assert conn.execute(query).fetchall() == before
    assert conn.execute('SELECT * FROM lineage_edges').fetchall() == edges
    assert _dump(tmp_path / 'hot.db', FROZEN) == frozen
    assert conn.execute("SELECT count(*) FROM forget_ledger WHERE rule='document_body' AND status='done'"
                        ).fetchone()[0] == 2
    conn.close()


@pytest.mark.parametrize('change', ['pin', 'event', 'round_pin', 'link', 'recrawl', 'wiki', 'evidence'])
def test_document_bodies_recheck_references_under_the_write_lock(tmp_path, change):
    conn, rounds, docs = _linked_docs(tmp_path)
    worker = MetabolismWorker(tmp_path / 'hot.db', ArchiveStore(tmp_path / 'a.sqlite3', 64 * 1024**2),
                              {'mode': 'enforce'}, wiki_root=tmp_path / 'knowledge')
    late, fired = docs['late'], []

    def publish():
        if not fired:  # after candidates were chosen, before the write lock
            fired.append(1)
            if change == 'pin':
                conn.execute("INSERT INTO storage_pins VALUES ('document',?,'')", (late,))
            elif change == 'event':
                conn.execute("INSERT INTO round_events(round_id,sequence,event_type,payload_json,created_at) "
                             "VALUES (?,9,'X',?,?)", (rounds['fresh'], json.dumps({'d': late}), NEW_DOC))
            elif change == 'round_pin':
                conn.execute("INSERT INTO storage_pins VALUES ('round',?,'')", (rounds['low'],))
            elif change == 'link':
                conn.execute('INSERT INTO lineage_edges SELECT r.k,d.k,1,1 FROM lineage_round_id r,'
                             'lineage_document_id d WHERE r.value=? AND d.value=?', (rounds['fresh'], late))
            elif change == 'recrawl':
                conn.execute('UPDATE documents SET crawled_at=? WHERE id=?', (NEW_DOC, late))
            elif change == 'evidence':
                conn.execute('INSERT INTO experiment_events(body_json) VALUES (?)', (json.dumps({'d': late}),))
            else:
                (tmp_path / 'knowledge/wiki/sources/late.md').write_text(f'---\nsource_id: {late}\n---\nx')
            conn.commit()

    class Racing(sqlite3.Connection):
        def execute(self, sql, *args):
            if sql == 'BEGIN IMMEDIATE' and sys._getframe(1).f_code.co_name == 'rule_document_bodies':
                publish()
            return super().execute(sql, *args)

    _run_bodies(worker, tmp_path, factory=Racing)
    assert fired
    cleared = _cleared(tmp_path, docs)
    assert 'late' not in cleared
    if change != 'round_pin':
        assert 'one' in cleared
    conn.close()


async def test_cleared_bodies_are_not_refilled_searched_or_lost_from_rearchived_rounds(tmp_path):
    from sovereign_hall.core import Document
    from sovereign_hall.services.database import DatabaseService
    from sovereign_hall.services.research_memory import ResearchCompactor

    db = DatabaseService(str(tmp_path / 'hot.db'))
    await db._init_db()
    try:
        def doc(i, text):
            return Document(id=f'doc-{i}', title=f'Snippet {i}', source='fixture',
                            url=f'https://example.test/{i}', content=text)
        texts = [f'Search snippet number {i} carries enough distinct words to store.' for i in range(3)]
        assert await db.add_documents_batch([doc(i, t) for i, t in enumerate(texts)]) == 3
        raw = sqlite3.connect(tmp_path / 'hot.db')
        raw.row_factory = sqlite3.Row
        rows = [dict(r) for r in raw.execute('SELECT * FROM documents ORDER BY id')]
        raw.execute("UPDATE documents SET content='' WHERE id IN ('doc-0','doc-1')")
        raw.commit()
        assert await db.add_document(doc(0, texts[0])) is False
        assert await db.add_documents_batch([doc(0, texts[0]), doc(1, texts[1] + ' changed page')]) == 0
        kept = [dict(r) for r in raw.execute('SELECT * FROM documents ORDER BY id')]
        assert [r['content'] for r in kept] == ['', '', texts[2]]
        assert [r['content_hash'] for r in kept] == [r['content_hash'] for r in rows]
        assert [r['id'] for r in await db.search_documents(query='Snippet')] == ['doc-2']

        archive = ArchiveStore(tmp_path / 'a.sqlite3', 64 * 1024**2)
        archive.put('round', 'r', {'documents': rows})
        snapshot = {'documents': [dict(r) for r in kept]}
        ResearchCompactor(db, archive)._restore_cleared_bodies('r', snapshot)
        assert snapshot['documents'] == rows
        raw.close()
    finally:
        await db.close()


def _forget_setup(tmp_path):
    """Bodies of one/shared/late cleared; one is cited as text, late inside a packed blob."""
    from sovereign_hall.services.compressed_json import pack_text
    conn, rounds, docs = _linked_docs(tmp_path)
    archive = ArchiveStore(tmp_path / 'archive.sqlite3', 64 * 1024**2)

    def worker(mode, **config):
        return MetabolismWorker(tmp_path / 'hot.db', archive, {'mode': mode, **config},
                                wiki_root=tmp_path / 'knowledge')
    for _ in range(3):
        _run_bodies(worker('enforce'), tmp_path)
    assert _cleared(tmp_path, docs) == {'one', 'shared', 'late'}
    conn.execute('CREATE TABLE notes(body BLOB)')
    conn.execute('INSERT INTO notes VALUES (?)', (pack_text(f'cites {docs["late"]} ' + 'pad ' * 200),))
    conn.execute('INSERT INTO committee_turns VALUES (1,?,?)', ('cm-low', f'see {docs["one"]}'))
    locator = archive.put('document', docs['shared'], {'content': 'cold body ' * 100})
    conn.execute("INSERT INTO archived_payloads VALUES ('document',?,?,1)", (docs['shared'], json.dumps(locator)))
    conn.commit()
    return conn, rounds, docs, archive, worker, ('document', locator['key'], locator['revision'])


def _run_forget(worker, tmp_path, factory=sqlite3.Connection):
    conn = sqlite3.connect(tmp_path / 'hot.db', factory=factory)
    try:
        assert worker.scan(conn, float('inf'))
        return worker.rule_document_forget(conn, worker.refresh_values(conn), time.monotonic() + 5,
                                           scan_complete=True)
    finally:
        conn.close()


def test_document_forget_deletes_only_unreferenced_cleared_documents(tmp_path):
    conn, rounds, docs, archive, worker, cold = _forget_setup(tmp_path)
    frozen = _dump(tmp_path / 'hot.db', FROZEN)
    table = lambda: conn.execute('SELECT * FROM documents ORDER BY id').fetchall()  # noqa: E731
    before = table()
    planned = _run_forget(worker('observe'), tmp_path)
    assert planned['documents'] == 1 and table() == before and not archive.tombstoned([cold])

    report = _run_forget(worker('enforce'), tmp_path)
    assert report['documents'] == 1 and report['bytes'] > 0
    gone = docs['shared']
    assert {r[0] for r in before} - {r[0] for r in table()} == {gone}
    assert conn.execute('SELECT count(*) FROM lineage_document_id WHERE value=?', (gone,)).fetchone()[0] == 0
    assert conn.execute('SELECT count(*) FROM lineage_edges WHERE document_id NOT IN '
                        '(SELECT k FROM lineage_document_id)').fetchone()[0] == 0
    assert conn.execute("SELECT count(*) FROM archived_payloads WHERE record_id=?", (gone,)).fetchone()[0] == 0
    assert document_fingerprint_seen(conn, 'http://x/shared', 'hash-shared')
    assert archive.tombstoned([cold])
    assert _dump(tmp_path / 'hot.db', FROZEN) == frozen
    ids = [json.loads(d)['ids'] for (d,) in conn.execute(
        "SELECT detail FROM forget_ledger WHERE rule='document_forget' AND status='done'")]
    assert sorted(i for group in ids for i in group) == [gone]
    assert _run_forget(worker('enforce'), tmp_path)['candidates'] == 0
    conn.close()


@pytest.mark.parametrize('change', ['link', 'cite'])
def test_document_forget_rechecks_links_under_the_write_lock(tmp_path, change):
    conn, rounds, docs, archive, worker, cold = _forget_setup(tmp_path)

    class Racing(sqlite3.Connection):
        def execute(self, sql, *args):
            if sql == 'BEGIN IMMEDIATE' and sys._getframe(1).f_code.co_name == 'rule_document_forget':
                if change == 'link':
                    conn.execute('INSERT INTO lineage_edges SELECT r.k,d.k,1,1 FROM lineage_round_id r,'
                                 'lineage_document_id d WHERE r.value=? AND d.value=?',
                                 (rounds['fresh'], docs['shared']))
                else:
                    conn.execute('INSERT INTO committee_turns VALUES (2,?,?)', ('cm-x', docs['shared']))
                conn.commit()
            return super().execute(sql, *args)

    report = _run_forget(worker('enforce'), tmp_path, factory=Racing)
    assert report['documents'] == 0 and report['guarded'] == 1
    assert conn.execute('SELECT count(*) FROM documents WHERE id=?', (docs['shared'],)).fetchone()[0] == 1
    assert not archive.tombstoned([cold])
    conn.close()


def test_citation_scan_is_incremental_and_sweeps_rewritten_rows(tmp_path):
    conn = _hot_db(tmp_path / 'hot.db')
    conn.executemany('INSERT INTO committee_turns VALUES (?,?,?)', [(i, 'm', f'row {i}') for i in range(1, 501)])
    conn.commit()
    worker, _ = _worker(tmp_path, scan_chunk_rows=100, value_refresh_seconds=0)
    assert worker._text_document_refs(conn, time.monotonic() - 1) is None  # no budget: not ready
    assert worker._text_document_refs(conn, float('inf')) == set()
    conn.execute("UPDATE committee_turns SET raw_output='doc_00000000cafe' WHERE id=3")
    conn.execute("INSERT INTO committee_turns VALUES (501,'m','doc_00000000beef')")
    assert worker._text_document_refs(conn, float('inf'), sweep=False) == {'doc_00000000beef'}
    assert worker._text_document_refs(conn, float('inf')) == {'doc_00000000beef', 'doc_00000000cafe'}
    conn.close()


def test_scan_sees_rows_inserted_after_a_partial_chunk(tmp_path):
    from sovereign_hall.services.metabolism import ensure_schema
    conn = _hot_db(tmp_path / 'hot.db')
    ensure_schema(conn)
    _add_round(conn, 'a')
    conn.commit()
    worker, _ = _worker(tmp_path)
    assert worker.scan(conn, float('inf')) and worker._doc_refs == {'doc_0123456789ab'}
    conn.execute("INSERT INTO round_events(round_id,sequence,event_type,payload_json,created_at) "
                 "VALUES ('r',9,'X','{\"d\":\"doc_00000000beef\"}',?)", (NEW_DOC,))
    conn.commit()
    assert worker.scan(conn, float('inf')) and 'doc_00000000beef' in worker._doc_refs
    conn.close()
