"""Lossless in-row packing of old committee parsed outputs."""
from __future__ import annotations

import json
import sqlite3
import time
from datetime import datetime, timedelta, timezone

from sovereign_hall.services.compressed_json import PACKED_TEXT_MAGIC, pack_text, unpack_text
from sovereign_hall.services.metabolism import MetabolismWorker
from sovereign_hall.services.storage_archive import ArchiveStore

OLD = (datetime.now(timezone.utc) - timedelta(days=60)).strftime('%Y-%m-%dT%H:%M:%S')
NEW = datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%S')


def _parsed(i):
    return json.dumps({'seat': f'seat-{i}', 'vote': 'approve', 'schema_valid': True,
                       'reasons': ['margin of safety is thin; ' * 20 + str(i)] * 6}, ensure_ascii=False)


def _db(path, rounds):
    """rounds: list of (round_id, status, completed_at, updated_at, turns[(raw, parsed)])."""
    conn = sqlite3.connect(path)
    conn.executescript('''
    CREATE TABLE research_rounds(id TEXT PRIMARY KEY, status TEXT, started_at TEXT, updated_at TEXT,
        completed_at TEXT);
    CREATE TABLE committee_meetings(id TEXT PRIMARY KEY, round_id TEXT);
    CREATE TABLE committee_turns(id INTEGER PRIMARY KEY AUTOINCREMENT, meeting_id TEXT, task_id TEXT,
        raw_output TEXT NOT NULL DEFAULT '', parsed_output_json TEXT NOT NULL DEFAULT '{}');
    ''')
    for rid, status, completed, updated, turns in rounds:
        conn.execute('INSERT INTO research_rounds VALUES (?,?,?,?,?)', (rid, status, updated, updated, completed))
        conn.execute('INSERT INTO committee_meetings VALUES (?,?)', ('m-' + rid, rid))
        for raw, parsed in turns:
            conn.execute('INSERT INTO committee_turns(meeting_id,raw_output,parsed_output_json) VALUES (?,?,?)',
                         ('m-' + rid, raw, parsed))
    conn.commit()
    return conn


def _worker(tmp_path, mode='enforce', **config):
    archive = ArchiveStore(tmp_path / 'archive.sqlite3', 64 * 1024**2)
    return MetabolismWorker(tmp_path / 'hot.db', archive, {'mode': mode, **config})


def _run(worker, path):
    conn = sqlite3.connect(path)
    try:
        from sovereign_hall.services.metabolism import ensure_schema
        ensure_schema(conn)
        return worker.rule_pack_turns(conn, time.monotonic() + 5)
    finally:
        conn.close()


def test_pack_text_roundtrip_and_passthrough():
    text = _parsed(1)
    packed = pack_text(text)
    assert packed.startswith(PACKED_TEXT_MAGIC) and len(packed) < len(text.encode()) * .75
    assert unpack_text(packed) == text
    assert pack_text('{"a":1}') is None  # not worth it
    assert unpack_text('{"a":1}') == '{"a":1}' and unpack_text(None) is None
    assert unpack_text(b'other-bytes') == b'other-bytes'


async def test_offline_meeting_pack_preserves_readers_and_honors_closed_parent(tmp_path, monkeypatch, capsys):
    from sovereign_hall.scripts.pack_research_transcripts import pack_history
    from sovereign_hall.services import db_inspector
    from sovereign_hall.services.database import DatabaseService
    path = tmp_path/'primary.db'
    db = DatabaseService(str(path))
    await db._init_db()
    await db.close()
    with sqlite3.connect(path) as conn:
        for ident, completed, status in [('old', OLD, 'completed'), ('new', NEW, 'completed'), ('live', None, 'running')]:
            conn.execute('''INSERT INTO research_rounds(id,base_topic,research_objective,status,current_stage,
                started_at,updated_at,completed_at) VALUES (?,'银行','讨论',?,'stage',?,?,?)''', (ident,status,OLD,OLD,completed))
            conn.execute('INSERT INTO meetings(id,discussion,vote_details,action_items,round_id) VALUES (?,?,?,?,?)',
                (ident,'原文和百分比 4.8%\n'*120, _parsed(1), _parsed(2), ident))
    before = await db.get_meetings()
    await db.close()
    assert pack_history(path)['meetings'] == 1
    report = pack_history(path, apply=True)
    assert report['fields'] == 3 and report['main_bytes'] > 0
    with sqlite3.connect(path) as conn:
        assert dict(conn.execute('SELECT id, typeof(discussion) FROM meetings')) == {'live':'text','new':'text','old':'blob'}
    assert not pack_history(path, apply=True)['applied']
    assert await db.get_meetings() == before
    await db.close()
    monkeypatch.setattr(db_inspector, 'DB_FILE', str(path))
    db_inspector.show_meetings()
    assert '原文和百分比 4.8%' in capsys.readouterr().out


def test_enforce_packs_only_old_closed_evicted_turns_losslessly(tmp_path):
    path = tmp_path / 'hot.db'
    conn = _db(path, [
        ('old', 'completed', OLD, OLD, [('', _parsed(1)), ('kept raw ' * 200, _parsed(2)), ('', '{}')]),
        ('recent', 'completed', NEW, NEW, [('', _parsed(3))]),
        ('later', 'failed', OLD, OLD, [('', _parsed(4))]),
    ])
    before = conn.execute('SELECT id,raw_output,parsed_output_json FROM committee_turns ORDER BY id').fetchall()
    conn.close()
    report = _run(_worker(tmp_path), path)
    assert report['turns'] == 2 and report['bytes'] > 0
    conn = sqlite3.connect(path)
    rows = {r[0]: r for r in conn.execute('SELECT id,raw_output,parsed_output_json FROM committee_turns')}
    packed = {i for i, (_, _, p) in rows.items() if isinstance(p, bytes)}
    assert packed == {1, 5}  # old evicted turn and the old failed round; not raw-kept, tiny or recent
    for turn_id, raw, parsed in before:
        assert rows[turn_id][1] == raw and unpack_text(rows[turn_id][2]) == parsed
    # The recent round (turn 4) blocks the cursor so it is revisited once it ages.
    assert int(conn.execute("SELECT value FROM metabolism_state WHERE key='pack_turns_cursor'").fetchone()[0]) == 3
    ledger = conn.execute("SELECT status,detail FROM forget_ledger WHERE rule='pack_turns'").fetchall()
    assert ledger and all(s == 'done' and json.loads(d)['lossless'] for s, d in ledger)
    conn.close()
    assert _run(_worker(tmp_path), path)['turns'] == 0  # idempotent: packed rows are BLOBs now


def test_orphan_or_abandoned_rounds_do_not_block_the_cursor(tmp_path):
    path = tmp_path / 'hot.db'
    conn = _db(path, [
        ('stale', 'running', None, OLD, [('', _parsed(1))]),
        ('done', 'completed', OLD, OLD, [('', _parsed(2))]),
    ])
    conn.execute('INSERT INTO committee_turns(meeting_id,raw_output,parsed_output_json) VALUES (?,?,?)',
                 ('m-missing', '', _parsed(3)))
    conn.commit()
    conn.close()
    report = _run(_worker(tmp_path), path)
    assert report['turns'] == 1 and report['cursor'] == 3
    conn = sqlite3.connect(path)
    kinds = dict(conn.execute('SELECT id,typeof(parsed_output_json) FROM committee_turns'))
    assert kinds == {1: 'text', 2: 'blob', 3: 'text'}
    conn.close()


def test_observe_mode_plans_without_writing(tmp_path):
    path = tmp_path / 'hot.db'
    conn = _db(path, [('old', 'completed', OLD, OLD, [('', _parsed(i)) for i in range(3)])])
    before = conn.execute('SELECT * FROM committee_turns ORDER BY id').fetchall()
    conn.close()
    worker = _worker(tmp_path, mode='observe')
    for _ in range(2):
        assert _run(worker, path)['turns'] == 3
    conn = sqlite3.connect(path)
    assert conn.execute('SELECT * FROM committee_turns ORDER BY id').fetchall() == before
    assert conn.execute("SELECT value FROM metabolism_state WHERE key='pack_turns_cursor'").fetchone() is None
    assert conn.execute("SELECT count(*),min(status) FROM forget_ledger WHERE rule='pack_turns'").fetchone() == (
        1, 'planned')
    conn.close()


def test_concurrent_rewrite_is_not_overwritten(tmp_path, monkeypatch):
    path = tmp_path / 'hot.db'
    _db(path, [('old', 'completed', OLD, OLD, [('', _parsed(1))])]).close()
    import sovereign_hall.services.compressed_json as cj
    original = cj.pack_text

    def racing_pack(text, **kw):
        other = sqlite3.connect(path)
        other.execute('UPDATE committee_turns SET parsed_output_json=? WHERE id=1', (_parsed(9),))
        other.commit()
        other.close()
        return original(text, **kw)

    monkeypatch.setattr(cj, 'pack_text', racing_pack)
    report = _run(_worker(tmp_path), path)
    assert report['bytes'] == 0
    conn = sqlite3.connect(path)
    assert conn.execute('SELECT parsed_output_json FROM committee_turns').fetchone()[0] == _parsed(9)
    conn.close()


async def test_committee_store_and_round_snapshot_read_packed_turns(tmp_path):
    from sovereign_hall.services.committee_meeting_store import CommitteeMeetingStore
    from sovereign_hall.services.database import DatabaseService
    from sovereign_hall.services.research_memory import round_snapshot
    db = DatabaseService(str(tmp_path / 'store.db'))
    await db._init_db()
    try:
        conn = await db._get_connection()
        await conn.execute("INSERT INTO research_rounds(id,base_topic,research_objective,status,current_stage,"
                           "started_at,updated_at,completed_at) VALUES('r1','topic','objective','completed',"
                           "'done','2020','2020','2020')")
        await conn.commit()
        store = CommitteeMeetingStore(db)
        meeting = await store.start_or_resume(round_id='r1', proposal={'ticker': 'AAA', 'thesis': 't'},
                                              review_depth='full')
        task = await store.begin_task(meeting_id=meeting, stage='vote', seat_role='risk', seat_label='risk',
                                      session_id='s', input_hash='h', prompt_version='v')
        parsed = json.loads(_parsed(7))
        await store.finish_task(task_id=task, meeting_id=meeting, stage='vote', seat_label='risk',
                                status='completed', raw_output='raw', parsed_output=parsed, parse_mode='json')
        text = (await (await conn.execute('SELECT parsed_output_json FROM committee_turns')).fetchone())[0]
        await conn.execute('UPDATE committee_turns SET parsed_output_json=?', (pack_text(text),))
        await conn.commit()
        loaded = await store.load_task(meeting_id=meeting, stage='vote', seat_label='risk', input_hash='h')
        assert loaded['parsed_output'] == parsed
    finally:
        await db.close()
    sync = sqlite3.connect(tmp_path / 'store.db')
    sync.row_factory = sqlite3.Row
    try:
        snapshot = round_snapshot(sync, 'r1')
        assert [t['parsed_output_json'] for t in snapshot['committee_turns']] == [text]
    finally:
        sync.close()
