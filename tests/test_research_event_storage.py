"""Research admission may reclaim audit bytes without changing the audit."""
from contextlib import closing
import json
import sqlite3
from types import SimpleNamespace

import pytest

from sovereign_hall.application.get_system_status import get_system_status
from sovereign_hall.application.run_research_round import ResearchRoundCoordinator
from sovereign_hall.services.compressed_json import unpack_text
from sovereign_hall.services.database import DatabaseService
from sovereign_hall.services.metabolism import MetabolismWorker, ensure_schema
from sovereign_hall.services.research_event_storage import pack_research_event_history
from sovereign_hall.services.research_memory import ProtectionPolicy, round_snapshot


@pytest.mark.asyncio
async def test_packed_research_events_reach_status_snapshot_and_reference_checks(tmp_path):
    path = tmp_path / 'primary.db'
    db = DatabaseService(str(path))
    document = 'doc_0123456789ab'
    evidence = {'contract': 'controlled', 'documents': [
        {'id': document, 'publication_time_known': True, 'excerpt': '披露原文。' * 500},
    ]}
    search = {'selected': ['核验来源时间'], 'audit': ['原条件和来源'] * 500}
    try:
        await db._init_db()
        coordinator = ResearchRoundCoordinator(db)
        round_state = await coordinator.start(base_topic='测试', research_objective='核验证据')
        await coordinator.record_event(round_state.id, 'SearchQueriesValidated', search)
        await coordinator.record_event(round_state.id, 'EvidenceTimeContextPrepared', evidence)

        status = await get_system_status(db)
        assert json.loads(status['latest_round']['latest_event']['payload_json']) == evidence
        assert status['search_query_gate']['selected'] == search['selected']
        assert status['evidence_time_context']['publication_time_known_count'] == 1
    finally:
        await db.close()

    with closing(sqlite3.connect(path)) as conn:
        conn.row_factory = sqlite3.Row
        assert [r[0] for r in conn.execute(
            "SELECT typeof(payload_json) FROM round_events ORDER BY id")][-2:] == ['text', 'blob']
        saved = round_snapshot(conn, round_state.id)['round_events']
        assert json.loads(saved[-1]['payload_json']) == evidence
        policy = ProtectionPolicy(conn)
        assert 'json_reference:round_events.payload_json' in policy.document_reasons({'id': document})
        worker = MetabolismWorker(path, None, {'mode': 'observe'})
        assert worker.scan(conn, float('inf'))
        assert worker._doc_refs == {document}


def test_history_packing_rolls_back_whole_batch_and_retries_idempotently(tmp_path):
    path = tmp_path / 'primary.db'
    raw = json.dumps({'prediction_id': 'p0', 'evidence': '披露数据 7.2%\n' * 400}, ensure_ascii=False)
    with closing(sqlite3.connect(path)) as conn:
        ensure_schema(conn)
        conn.execute('CREATE TABLE round_events(id INTEGER PRIMARY KEY,event_type TEXT,payload_json TEXT)')
        conn.executemany('INSERT INTO round_events VALUES (?,?,?)', [
            (1, 'EvidenceTimeContextPrepared', raw),
            (2, 'ResearchInputFrozen', raw),
            (3, 'PredictionValidationWindowApplied', raw),
        ])
        conn.execute("CREATE TRIGGER fail_second BEFORE UPDATE ON round_events WHEN NEW.id=2 "
                     "BEGIN SELECT RAISE(ABORT,'batch interrupted'); END")
        conn.commit()

        with pytest.raises(sqlite3.IntegrityError, match='batch interrupted'):
            pack_research_event_history(path)
        assert conn.execute('SELECT payload_json FROM round_events ORDER BY id').fetchall() == [(raw,)] * 3
        assert conn.execute('SELECT COUNT(*) FROM metabolism_state').fetchone() == (0,)
        conn.execute('DROP TRIGGER fail_second')
        conn.commit()

        result = pack_research_event_history(path)
        assert result['events_packed'] == 2 and result['bytes_saved'] > 0
        assert not result['can_continue']
        assert pack_research_event_history(path)['events_packed'] == 0
        values = conn.execute('SELECT payload_json FROM round_events ORDER BY id').fetchall()
        assert all(unpack_text(row[0]) == raw for row in values)
        assert conn.execute("SELECT json_extract(payload_json,'$.prediction_id') FROM round_events "
                            "WHERE id=3").fetchone() == ('p0',)
