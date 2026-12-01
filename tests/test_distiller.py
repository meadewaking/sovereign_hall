"""Sleep-time distillation: validated digests, bounded insight ops, deterministic credit."""
from __future__ import annotations

import asyncio
import json
import sqlite3
import time
from datetime import datetime, timedelta, timezone

import aiosqlite

from sovereign_hall.services import distiller as D
from sovereign_hall.services.metabolism import _digested

OLD_DAY = (datetime.now(timezone.utc) - timedelta(days=30)).strftime('%Y-%m-%d')
NEW_DAY = datetime.now(timezone.utc).strftime('%Y-%m-%d')


def _db(path, rounds):
    conn = sqlite3.connect(path)
    conn.executescript('''
    CREATE TABLE research_rounds(id TEXT PRIMARY KEY, base_topic TEXT, status TEXT, completed_at TEXT);
    CREATE TABLE execution_intents(id TEXT PRIMARY KEY, decision_id TEXT, round_id TEXT, ticker TEXT,
        direction TEXT, target_position REAL, confidence REAL, status TEXT);
    CREATE TABLE price_predictions(id TEXT PRIMARY KEY, round_id TEXT, decision_id TEXT, ticker TEXT,
        direction TEXT, confidence REAL, status TEXT, result TEXT);
    CREATE TABLE report_conclusions(id INTEGER PRIMARY KEY, round_id TEXT, ticker TEXT, conclusion TEXT,
        risks TEXT, position TEXT, confidence REAL);
    CREATE TABLE reflection_summary(id INTEGER PRIMARY KEY, round_id TEXT, lessons_learned TEXT);
    CREATE TABLE round_value(round_id TEXT PRIMARY KEY, value REAL NOT NULL, importance REAL NOT NULL DEFAULT 0,
        base_l REAL NOT NULL DEFAULT 0, insight_credit REAL NOT NULL DEFAULT 0, completed_day TEXT,
        updated_at TEXT NOT NULL);
    ''')
    for i, (round_id, value, day) in enumerate(rounds):
        conn.execute("INSERT INTO research_rounds VALUES (?,?,?,?)", (round_id, '半导体', 'completed', day))
        conn.execute("INSERT INTO execution_intents VALUES (?,?,?,?,?,?,?,?)",
                     (f'intent_{i:08d}', f'decision_{i:08d}', round_id, f'60{i:04d}.SH', 'long', .1, .7, 'filled'))
        conn.execute("INSERT INTO price_predictions VALUES (?,?,?,?,?,?,?,?)",
                     (f'pred_{i:08d}', round_id, f'decision_{i:08d}', f'60{i:04d}.SH', 'up', .7, 'pending', 'unknown'))
        conn.execute("INSERT INTO report_conclusions(round_id,ticker,conclusion,risks) VALUES (?,?,?,?)",
                     (round_id, f'60{i:04d}.SH', '产能利用率回升', '需求不及预期'))
        conn.execute("INSERT INTO reflection_summary(round_id,lessons_learned) VALUES (?,?)",
                     (round_id, '先核对订单再看估值'))
        conn.execute("INSERT INTO round_value(round_id,value,completed_day,updated_at) VALUES (?,?,?,?)",
                     (round_id, value, day, NEW_DAY))
    conn.commit()
    D.ensure_schema(conn)
    return conn


class FakeLLM:
    def __init__(self, *answers):
        self.answers, self.calls = list(answers), []

    async def chat(self, system, user, **kwargs):
        self.calls.append((system, user))
        answer = self.answers.pop(0) if self.answers else {}
        return json.dumps(answer, ensure_ascii=False) if isinstance(answer, dict) else answer


def test_digest_keeps_every_decision_and_rejects_invented_ids(tmp_path):
    conn = _db(tmp_path / 'hot.db', [('round_aaaaaaaa', 5., OLD_DAY)])
    facts = D.round_facts(conn, 'round_aaaaaaaa')
    assert D.validate_narrative('看多 600000.SH，订单回升', facts, 1536) is None
    assert D.validate_narrative('看多 600000.SH，参见 decision_99999999', facts, 1536).startswith('invented_ids')
    assert D.validate_narrative('订单回升', facts, 1536).startswith('missing_tickers')
    assert D.validate_narrative('x' * 2000 + '600000.SH', facts, 1536) == 'oversized'
    row = D.compose_digest(conn, facts, '', D.DIGEST_POLICY)
    for required in ('intent_00000000', 'decision_00000000', 'pred_00000000', '600000.SH'):
        assert required in row[2]


def test_llm_digest_falls_back_and_is_never_overwritten_by_deterministic(tmp_path):
    rounds = [('round_low00000', 1., NEW_DAY), ('round_high0000', 9., NEW_DAY), ('round_mid00000', 5., NEW_DAY)]
    path = tmp_path / 'hot.db'
    conn = _db(path, rounds)
    # Above-median rounds are reserved for the LLM within the grace period.
    report = D.digest_backlog(conn, {r: v for r, v, _ in rounds}, time.monotonic() + 5)
    digested = {r for (r,) in conn.execute('SELECT round_id FROM round_digest')}
    assert report['digested'] == 2 and digested == {'round_low00000', 'round_mid00000'}

    llm = FakeLLM({'narrative': '看多 600001.SH：订单回升，风险是需求不及预期。'})
    out = asyncio.run(D.Distiller(path, {'qa_sample_ratio': 0}, llm=llm).run(budget_seconds=30))
    assert out['llm_digests'] == 1
    text, policy = conn.execute("SELECT digest_text,policy FROM round_digest WHERE round_id='round_high0000'").fetchone()
    assert policy == D.LLM_POLICY and '订单回升' in text and 'pred_00000001' in text

    facts = D.round_facts(conn, 'round_high0000')
    D.save_digest(conn, D.compose_digest(conn, facts, 'det', D.DIGEST_POLICY))
    conn.commit()
    assert conn.execute("SELECT policy FROM round_digest WHERE round_id='round_high0000'").fetchone()[0] == D.LLM_POLICY

    # An invented ID is rejected and the round still gets a deterministic digest.
    conn.execute("DELETE FROM round_digest WHERE round_id='round_high0000'")
    conn.commit()
    llm = FakeLLM({'narrative': '600001.SH 参见 decision_deadbeef'})
    out = asyncio.run(D.Distiller(path, {'qa_sample_ratio': 0}, llm=llm).run(budget_seconds=30))
    assert out['rejected'] == 1 and out['fallback_digests'] == 1
    assert conn.execute("SELECT policy FROM round_digest WHERE round_id='round_high0000'").fetchone()[0] == D.DIGEST_POLICY


def test_digest_makes_round_eligible_for_forgetting(tmp_path):
    conn = _db(tmp_path / 'hot.db', [('round_aaaaaaaa', 1., OLD_DAY)])
    query = f"SELECT count(*) FROM research_rounds r WHERE {_digested(conn, 'r.id')}"
    assert conn.execute(query).fetchone()[0] == 0
    D.digest_backlog(conn, {'round_aaaaaaaa': 1.}, time.monotonic() + 5)
    assert conn.execute(query).fetchone()[0] == 1


def test_insight_operations_are_validated_and_versioned(tmp_path):
    conn = _db(tmp_path / 'hot.db', [])
    batch = ['round_a0000000', 'round_b0000000']
    report = D.apply_operations(conn, '半导体', [
        {'op': 'ADD', 'kind': 'rule', 'text': '订单先行于估值修复', 'evidence_rounds': batch},
        {'op': 'ADD', 'text': '无证据', 'evidence_rounds': []},
        {'op': 'ADD', 'text': '编造证据', 'evidence_rounds': ['round_zzzzzzzz']},
        {'op': 'ADD', 'text': '引用 decision_12345678', 'evidence_rounds': batch[:1]},
        {'op': 'ADD', 'text': 'x' * 401, 'evidence_rounds': batch[:1]},
        {'op': 'ADD', 'kind': 'thesis', 'text': '库存周期见底', 'evidence_rounds': batch[1:]},
    ], batch, {})
    assert report['ADD'] == 2 and report['rejected'] == 4
    first, second = [r[0] for r in conn.execute(
        "SELECT id FROM distilled_insights WHERE invalid_at IS NULL ORDER BY text DESC")]

    report = D.apply_operations(conn, '半导体', [
        {'op': 'UPDATE', 'id': first, 'text': '订单先行于估值修复（需两个季度确认）', 'evidence_rounds': ['round_c0000000']},
    ], ['round_c0000000'], {})
    assert report['UPDATE'] == 1
    updated = D._resolve(conn, first)
    assert updated != first and conn.execute(
        'SELECT version,evidence_rounds FROM distilled_insights WHERE id=?', (updated,)).fetchone() == (
        2, json.dumps(['round_a0000000', 'round_b0000000', 'round_c0000000']))

    report = D.apply_operations(conn, '半导体', [
        {'op': 'MERGE', 'ids': [updated, second], 'text': '订单与库存共同确认拐点', 'evidence_rounds': []},
        {'op': 'MERGE', 'ids': [first, second], 'text': '已退役不可合并', 'evidence_rounds': []},
    ], [], {})
    assert report == {'ADD': 0, 'UPDATE': 0, 'MERGE': 1, 'INVALIDATE': 0, 'rejected': 1}
    merged = D._resolve(conn, second)
    assert D._resolve(conn, first) == merged

    report = D.apply_operations(conn, '半导体', [{'op': 'INVALIDATE', 'id': merged, 'reason': '被证伪'}], [], {})
    assert report['INVALIDATE'] == 1 and D._resolve(conn, first) is None
    retired = conn.execute('SELECT count(*) FROM distilled_insights WHERE invalid_at IS NOT NULL').fetchone()[0]
    assert retired == 4 and conn.execute(
        'SELECT count(*) FROM distilled_insights WHERE invalid_at IS NULL').fetchone()[0] == 0


def test_insight_budget_drops_retired_then_worst(tmp_path):
    conn = _db(tmp_path / 'hot.db', [])
    D.apply_operations(conn, 'T', [{'op': 'ADD', 'text': f'规律{i}' * 20, 'evidence_rounds': ['round_a0000000']}
                                   for i in range(5)], ['round_a0000000'], {})
    ids = [r[0] for r in conn.execute('SELECT id FROM distilled_insights ORDER BY id')]
    conn.execute('UPDATE distilled_insights SET helpful=10 WHERE id=?', (ids[0],))
    conn.execute('UPDATE distilled_insights SET invalid_at=? WHERE id=?', (D._now(), ids[1]))
    size = conn.execute('SELECT length(CAST(text AS BLOB))+length(evidence_rounds)+256 FROM distilled_insights '
                        'WHERE id=?', (ids[0],)).fetchone()[0]
    assert D.enforce_insight_budget(conn, size * 2) == 3
    left = {r[0] for r in conn.execute('SELECT id FROM distilled_insights')}
    assert ids[0] in left and ids[1] not in left and len(left) == 2


def test_exposure_credit_and_outcome_invalidation(tmp_path):
    path = tmp_path / 'hot.db'
    rounds = [(f'round_{i:08d}', 1., NEW_DAY) for i in range(6)]
    conn = _db(path, rounds)
    D.apply_operations(conn, '半导体', [{'op': 'ADD', 'text': '逢低加仓', 'evidence_rounds': ['round_00000000']}],
                       ['round_00000000'], {})
    conn.commit()
    insight = conn.execute('SELECT id FROM distilled_insights').fetchone()[0]
    prompt = f'【提炼规律】\n[{insight}] 逢低加仓 | helpful=0'
    for round_id, _, _ in rounds:
        assert D.record_insight_exposure(path, round_id, prompt) == 1
    assert D.record_insight_exposure(path, None, prompt) == 0

    # Unsettled predictions are never credited.
    assert D.credit_outcomes(path)['credited'] == 0
    conn.execute("UPDATE price_predictions SET status='validated',result='correct' WHERE round_id='round_00000000'")
    conn.execute("UPDATE price_predictions SET status='validated',result='wrong' WHERE round_id<>'round_00000000'")
    conn.commit()
    report = D.credit_outcomes(path)
    assert report == {'rounds': 6, 'credited': 6, 'invalidated': 1}
    helpful, harmful, exposures, status = conn.execute(
        'SELECT helpful,harmful,exposures,status FROM distilled_insights').fetchone()
    assert (helpful, harmful, exposures, status) == (1., 5., 6, 'invalidated_by_outcome')
    assert D.credit_outcomes(path)['credited'] == 0  # idempotent


def test_credit_feeds_round_value(tmp_path):
    path = tmp_path / 'hot.db'
    conn = _db(path, [('round_00000000', 1., NEW_DAY), ('round_00000001', 1., NEW_DAY)])
    D.apply_operations(conn, '半导体', [{'op': 'ADD', 'text': '订单先行', 'evidence_rounds': ['round_00000000']}],
                       ['round_00000000'], {})
    conn.commit()
    insight = conn.execute('SELECT id FROM distilled_insights').fetchone()[0]
    D.record_insight_exposure(path, 'round_00000001', f'[{insight}]')
    conn.execute("UPDATE price_predictions SET status='validated',result='correct'")
    conn.commit()
    D.credit_outcomes(path)
    credit = dict(conn.execute('SELECT round_id,insight_credit FROM round_value'))
    assert credit == {'round_00000000': 1., 'round_00000001': 0.}


def test_retrieval_is_point_in_time(tmp_path):
    path = tmp_path / 'hot.db'
    conn = _db(path, [])
    D.apply_operations(conn, '半导体', [{'op': 'ADD', 'text': '订单先行', 'evidence_rounds': ['round_a0000000']}],
                       ['round_a0000000'], {}, available_at='2026-10-01T00:00:00+00:00')
    old = conn.execute('SELECT id FROM distilled_insights').fetchone()[0]
    conn.execute("UPDATE distilled_insights SET available_at='2026-10-01T00:00:00+00:00'")
    conn.execute("UPDATE distilled_insights SET invalid_at='2026-11-01T00:00:00+00:00' WHERE id=?", (old,))
    conn.commit()

    async def lines(cutoff):
        async with aiosqlite.connect(path) as aconn:
            return await D.retrieve_insights(aconn, '半导体', [], cutoff, 6)

    assert asyncio.run(lines('2026-09-01T00:00:00+00:00')) == []
    assert old in asyncio.run(lines('2026-10-15T00:00:00+00:00'))[0]
    assert asyncio.run(lines('2026-11-15T00:00:00+00:00')) == []


def test_consolidation_consumes_only_settled_rounds_and_respects_call_budget(tmp_path):
    path = tmp_path / 'hot.db'
    rounds = [(f'round_{i:08d}', 1., OLD_DAY) for i in range(4)]
    conn = _db(path, rounds)
    D.digest_backlog(conn, {r: v for r, v, _ in rounds}, time.monotonic() + 5)
    conn.execute("UPDATE price_predictions SET status='validated',result='correct' WHERE round_id<>'round_00000003'")
    conn.commit()
    llm = FakeLLM({'ops': [{'op': 'ADD', 'text': '订单先行', 'evidence_rounds': ['round_00000000', 'round_00000003']},
                           {'op': 'ADD', 'text': '估值修复滞后', 'evidence_rounds': ['round_00000001']}]})
    out = asyncio.run(D.Distiller(path, {}, llm=llm).run(budget_seconds=30))
    assert out['insight_ops']['ADD'] == 1 and out['insight_ops']['rejected'] == 1
    assert {r for (r,) in conn.execute('SELECT round_id FROM insight_sources')} == {
        'round_00000000', 'round_00000001', 'round_00000002'}

    blocked = FakeLLM()
    out = asyncio.run(D.Distiller(path, {}, llm=blocked, budget_ok=lambda: False).run(budget_seconds=30))
    assert blocked.calls == [] and out['llm_calls'] == 0
