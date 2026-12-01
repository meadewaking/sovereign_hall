import json
from pathlib import Path
import sqlite3

import pytest

from sovereign_hall.services import research_history_repair as repair
from sovereign_hall.services.database import DatabaseService
from sovereign_hall.services.storage_archive import ArchiveStore


async def initialized_history(tmp_path):
    path = tmp_path/'research.db'
    db = DatabaseService(str(path))
    try:
        await db._init_db()
    finally:
        await db.close()
    with sqlite3.connect(path) as conn:
        conn.executemany('INSERT INTO price_predictions(id,ticker,direction,status,result,accuracy_score) '
                         "VALUES (?,'002415','long','validated','unknown',0)", [('missing-window',), ('has-window',)])
        conn.execute("UPDATE price_predictions SET predicted_at='2026-07-28T16:00:00',expected_days=1,"
                     "round_id='round',current_price=10,target_price=12,stop_loss=9,actual_hit_date='2026-07-29',"
                     "actual_hit_price=10.1,actual_return=.01 WHERE id='has-window'")
        event = dict(version='feedback_session_window_v3', prediction_id='has-window', result='unknown',
            start='2026-07-28T16:00:00', end='2026-07-29T16:00:00', endpoint_date='2026-07-29',
            calendar=[dict(trade_date=d, is_open=1, source_kind='exchange_calendar') for d in ('2026-07-28','2026-07-29')],
            bars=[dict(date='2026-07-29', open=10, low=9.5, high=11, close=10.1, adjustment='raw')])
        conn.execute("INSERT INTO round_events(round_id,sequence,event_type,payload_json,created_at) "
                     "VALUES ('round',1,'PredictionValidationWindowApplied',?,'2026-07-30')", (json.dumps(event),))
    return path


async def test_completed_versions_use_own_archives_and_misses_require_original_window(tmp_path):
    path = await initialized_history(tmp_path)
    archive = ArchiveStore(tmp_path/'archive.db')
    revisions = []
    with sqlite3.connect(path) as conn:
        for revision, outcome in [('1','correct'),('2','unknown')]:
            memory = dict(topic='安防', round_id='round', source_hash=revision, status='completed', failure_reason='轮次正常结束',
                          predictions=[dict(status='validated', result=outcome)])
            locator = archive.put('research_memory', 'round:' + revision, {'memory': memory})
            revisions.append((locator, memory))
            stub = json.dumps({'locator': locator, 'outcome': 'failure'})
            conn.execute("INSERT INTO research_memories VALUES ('round',?,'安防','2026-08-01','2026-07-28','completed',?)", (revision, stub))
    plan = repair.repair_history(path)
    assert plan['by_table']['price_predictions'] == {'verified_expiry': 1, 'legacy_window_not_provable': 1}
    assert not plan['applied'] and not (tmp_path/'storage_backups').exists()
    applied = repair.repair_history(path, apply=True)
    assert Path(applied['backup']).is_file() and applied['by_table'] == plan['by_table']
    with sqlite3.connect(applied['backup']) as backup:
        assert backup.execute("SELECT COUNT(*) FROM price_predictions WHERE status='validated' AND result='unknown'").fetchone()[0] == 2
    with sqlite3.connect(path) as conn:
        assert conn.execute('SELECT status,result,accuracy_score FROM price_predictions ORDER BY id').fetchall() == [
            ('validated','no_hit',0), ('unjudgeable','unknown',None)]
        assert conn.execute("SELECT json_extract(memory_json,'$.outcome') FROM research_memories ORDER BY source_hash").fetchall() == [('success',),('uncertain',)]
        assert conn.execute('SELECT count(*) FROM research_integrity_repairs').fetchone()[0] == 4
        conn.execute("UPDATE price_predictions SET status='validated', result='correct', accuracy_score=1 WHERE id='missing-window'")
    assert repair.repair_history(path, apply=True)['changes'] == {}
    assert all(ArchiveStore.read(locator)['memory'] == memory for locator, memory in revisions)


async def test_conflicting_new_adjudication_during_backup_aborts_all_changes(tmp_path, monkeypatch):
    path = await initialized_history(tmp_path)
    backup = repair.consistent_backup
    def intervene(source, destination):
        backup(source, destination)
        with sqlite3.connect(source) as writer:
            writer.execute("UPDATE price_predictions SET result='correct', accuracy_score=1 WHERE id='missing-window'")
    monkeypatch.setattr(repair, 'consistent_backup', intervene)
    with pytest.raises(RuntimeError, match='changed during repair'):
        repair.repair_history(path, apply=True)
    with sqlite3.connect(path) as conn:
        assert conn.execute('SELECT result FROM price_predictions ORDER BY id').fetchall() == [('unknown',), ('correct',)]
        assert not conn.execute("SELECT name FROM sqlite_master WHERE name='research_integrity_repairs'").fetchone()
