"""Sleep-time distillation: L1 round digests and outcome-scored L2/L3 insights.

* Round digest (L1): decision/prediction/committee facts are copied verbatim
  from the frozen tables; only the narrative is written by the LLM, validated
  (every decision/prediction ID present, no invented IDs, byte cap) and falls
  back to a deterministic narrative. A digest makes a closed round eligible for
  the metabolism's raw-text forgetting rules.
* Insights (L2/L3, ExpeL/ACE, Mem0): the LLM may only emit incremental
  ADD/UPDATE/MERGE/INVALIDATE operations over a bounded table. Old versions keep
  a one-line record with ``invalid_at``; retrieval is point-in-time.
* Credit is deterministic (no LLM judgement): once a round that was shown an
  insight has its predictions validated, correct -> helpful+1, wrong ->
  harmful+1, partial -> +0.5 each.
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import re
import sqlite3
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Optional

from .storage_archive import content_hash

logger = logging.getLogger(__name__)

DIGEST_POLICY = 'digest_v1'
LLM_POLICY = 'digest_llm_v1'
SETTLED = ('validated', 'execution_rejected', 'expired', 'cancelled')
_INSIGHT_ID = re.compile(r'insight_[0-9a-f]{16}')
_ANY_ID = re.compile(r'(?:intent|decision|round|proposal|prediction|pred|meeting|doc|insight)_[0-9A-Za-z]{6,}'
                     r'|[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}')

SCHEMA = (
    '''CREATE TABLE IF NOT EXISTS round_digest (
        round_id TEXT PRIMARY KEY, importance_score INTEGER NOT NULL, digest_text TEXT NOT NULL,
        key_decisions TEXT, key_predictions TEXT, lessons TEXT, source_doc_count INTEGER,
        source_turn_count INTEGER, source_event_count INTEGER, compacted_at TEXT NOT NULL,
        content_hash TEXT)''',
    '''CREATE TABLE IF NOT EXISTS distilled_insights(
        id TEXT PRIMARY KEY, scope_topic TEXT NOT NULL, scope_ticker TEXT, kind TEXT NOT NULL,
        text TEXT NOT NULL, evidence_rounds TEXT NOT NULL, helpful REAL NOT NULL DEFAULT 0,
        harmful REAL NOT NULL DEFAULT 0, exposures INTEGER NOT NULL DEFAULT 0,
        available_at TEXT NOT NULL, invalid_at TEXT, version INTEGER NOT NULL DEFAULT 1,
        status TEXT NOT NULL, successor TEXT, reason TEXT, updated_at TEXT NOT NULL) WITHOUT ROWID''',
    'CREATE INDEX IF NOT EXISTS idx_distilled_insights_scope ON distilled_insights(scope_topic,invalid_at)',
    '''CREATE TABLE IF NOT EXISTS insight_exposure(
        round_id TEXT NOT NULL, insight_id TEXT NOT NULL, at TEXT NOT NULL,
        credited INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(round_id,insight_id)) WITHOUT ROWID''',
    'CREATE INDEX IF NOT EXISTS idx_insight_exposure_pending ON insight_exposure(credited,round_id)',
    'CREATE TABLE IF NOT EXISTS insight_sources(round_id TEXT PRIMARY KEY, at TEXT NOT NULL) WITHOUT ROWID',
)

DEFAULTS = {
    'digest_rounds_per_step': 50,
    'digest_value_quantile': .5,      # at or below: deterministic digest right away
    'llm_digest_grace_days': 7,       # above-median rounds wait this long for an LLM narrative
    'digest_narrative_bytes': 1536,
    'deterministic_narrative_bytes': 768,
    'qa_sample_ratio': .1,
    'max_llm_calls_per_cycle': 10,
    'llm_call_timeout_seconds': 90,
    'insight_max_bytes': 4 * 1024**2,
    'insight_batch_rounds': 8,
    'insight_min_rounds': 3,
    'insight_text_chars': 400,
    'insight_invalidate_margin': 3,
    'insight_invalidate_exposures': 5,
    'insight_retrieval_limit': 6,
}


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _has_table(conn, name) -> bool:
    return conn.execute("SELECT 1 FROM sqlite_master WHERE name=?", (name,)).fetchone() is not None


def _columns(conn, table) -> set:
    return {row[1] for row in conn.execute(f'PRAGMA table_info("{table}")')}


def _clip(text: str, nbytes: int) -> str:
    raw = str(text or '').encode('utf-8')
    return raw[:max(0, nbytes)].decode('utf-8', 'ignore') if len(raw) > nbytes else str(text or '')


FACT_INDEXES = (('reflection_summary', 'round_id'), ('report_conclusions', 'round_id'),
                ('committee_turns', 'meeting_id'), ('proposals', 'round_id'), ('price_predictions', 'round_id'))


def ensure_schema(conn) -> None:
    for statement in SCHEMA:
        conn.execute(statement)
    # Per-round fact lookups otherwise full-scan these tables (seconds per round).
    for table, column in FACT_INDEXES:
        if _has_table(conn, table) and column in _columns(conn, table):
            conn.execute(f'CREATE INDEX IF NOT EXISTS idx_{table}_{column} ON "{table}"({column})')
    if 'policy' not in _columns(conn, 'round_digest'):
        conn.execute('ALTER TABLE round_digest ADD COLUMN policy TEXT')
    conn.commit()


def _select(conn, table, wanted, where, params=()) -> List[dict]:
    if not _has_table(conn, table):
        return []
    have = _columns(conn, table)
    columns = [c for c in wanted if c in have]
    if not columns or not all(c in have for c in re.findall(r'\b(round_id|meeting_id)\b', where)):
        return []
    cursor = conn.execute(f'SELECT {",".join(columns)} FROM "{table}" WHERE {where}', params)
    return [dict(zip(columns, row)) for row in cursor]


# --------------------------------------------------------------------- digests
def round_facts(conn, round_id: str) -> Optional[dict]:
    """Authoritative structured fields, copied verbatim (no LLM)."""
    found = _select(conn, 'research_rounds', ('id', 'base_topic', 'status', 'terminal_code', 'completed_at'),
                    'id=?', (round_id,))
    if not found:
        return None
    r = found[0]
    facts = {
        'round_id': round_id, 'topic': r.get('base_topic'), 'status': r.get('status'),
        'terminal_code': r.get('terminal_code'), 'completed_at': r.get('completed_at'),
        'decisions': _select(conn, 'execution_intents', (
            'id', 'decision_id', 'ticker', 'direction', 'target_position', 'confidence', 'status',
            'executed_at'), 'round_id=? ORDER BY id', (round_id,)),
        'predictions': _select(conn, 'price_predictions', (
            'id', 'decision_id', 'ticker', 'direction', 'confidence', 'current_price', 'target_price',
            'stop_loss', 'status', 'result', 'actual_return', 'validated_at'), 'round_id=? ORDER BY id',
            (round_id,)),
        'committee': _select(conn, 'committee_meetings', ('id', 'ticker', 'decision_id', 'outcome_code'),
                             'round_id=? ORDER BY id', (round_id,)),
        'proposals': _select(conn, 'proposals', ('proposal_id', 'ticker', 'direction', 'confidence', 'status'),
                             'round_id=? ORDER BY proposal_id', (round_id,)),
        'conclusions': _select(conn, 'report_conclusions', ('id', 'ticker', 'position', 'confidence'),
                               'round_id=? ORDER BY id', (round_id,)),
    }
    counts = {}
    if _has_table(conn, 'round_documents'):
        counts['documents'] = conn.execute('SELECT count(*) FROM round_documents WHERE round_id=?',
                                           (round_id,)).fetchone()[0]
    if _has_table(conn, 'committee_turns') and _has_table(conn, 'committee_meetings'):
        counts['turns'] = conn.execute(
            'SELECT count(*) FROM committee_turns WHERE meeting_id IN '
            '(SELECT id FROM committee_meetings WHERE round_id=?)', (round_id,)).fetchone()[0]
    if _has_table(conn, 'round_events'):
        counts['events'] = conn.execute('SELECT count(*) FROM round_events WHERE round_id=?',
                                        (round_id,)).fetchone()[0]
    facts['counts'] = counts
    return facts


def facts_block(facts: dict) -> str:
    lines = [f"轮次={facts['round_id']} | 议题={facts['topic']} | 状态={facts['status']}"
             f" | 终态={facts.get('terminal_code') or '-'} | 完成={facts.get('completed_at')}"]
    for d in facts['decisions']:
        lines.append(f"决策[{d.get('id')}] {d.get('ticker')} {d.get('direction')} 仓位={d.get('target_position')}"
                     f" 置信={d.get('confidence')} 状态={d.get('status')} 决策ID={d.get('decision_id')}")
    for p in facts['predictions']:
        lines.append(f"预测[{p.get('id')}] {p.get('ticker')} {p.get('direction')} 置信={p.get('confidence')}"
                     f" 现价={p.get('current_price')} 目标={p.get('target_price')} 止损={p.get('stop_loss')}"
                     f" 状态={p.get('status')} 结果={p.get('result')} 收益={p.get('actual_return')}")
    for m in facts['committee']:
        lines.append(f"投委会[{m.get('id')}] {m.get('ticker')} 结果={m.get('outcome_code')} 决策ID={m.get('decision_id')}")
    for p in facts['proposals']:
        lines.append(f"提案[{p.get('proposal_id')}] {p.get('ticker')} {p.get('direction')} 置信={p.get('confidence')}")
    for c in facts['conclusions']:
        lines.append(f"结论[{c.get('id')}] {c.get('ticker')} {c.get('position')} 置信={c.get('confidence')}")
    return '\n'.join(lines)


def _known_ids(facts: dict) -> set:
    ids = {facts['round_id']}
    for group, key in (('decisions', 'id'), ('decisions', 'decision_id'), ('predictions', 'id'),
                       ('predictions', 'decision_id'), ('committee', 'id'), ('committee', 'decision_id'),
                       ('proposals', 'proposal_id'), ('conclusions', 'id')):
        ids.update(str(item[key]) for item in facts[group] if item.get(key) is not None)
    return ids


def _required(facts: dict):
    ids = {str(d['id']) for d in facts['decisions'] if d.get('id')}
    ids |= {str(d['decision_id']) for d in facts['decisions'] if d.get('decision_id')}
    ids |= {str(p['id']) for p in facts['predictions'] if p.get('id')}
    tickers = {str(x['ticker']) for x in facts['decisions'] + facts['predictions'] if x.get('ticker')}
    return ids, tickers


def raw_material(conn, round_id: str, limit_chars: int = 12000) -> str:
    """Narrative source: conclusions, lessons, theses and hot committee turns."""
    parts = []
    for c in _select(conn, 'report_conclusions', ('id', 'ticker', 'conclusion', 'key_points', 'risks'),
                     'round_id=? ORDER BY id', (round_id,)):
        parts.append(f"结论[{c.get('id')}] {c.get('ticker')}: {c.get('conclusion') or ''}\n依据: "
                     f"{c.get('key_points') or ''}\n风险: {c.get('risks') or ''}")
    for r in _select(conn, 'reflection_summary', ('id', 'lessons_learned'), 'round_id=? ORDER BY id', (round_id,)):
        if r.get('lessons_learned'):
            parts.append(f"经验[{r['id']}]: {r['lessons_learned']}")
    for p in _select(conn, 'proposals', ('proposal_id', 'ticker', 'thesis'), 'round_id=?', (round_id,)):
        if p.get('thesis'):
            parts.append(f"提案[{p['proposal_id']}] {p.get('ticker')}: {p['thesis']}")
    if _has_table(conn, 'committee_turns') and _has_table(conn, 'committee_meetings'):
        for (text,) in conn.execute(
                "SELECT raw_output FROM committee_turns WHERE meeting_id IN (SELECT id FROM committee_meetings "
                "WHERE round_id=?) AND length(raw_output)>0 ORDER BY id", (round_id,)):
            parts.append(text)
            if sum(map(len, parts)) >= limit_chars:
                break
    return '\n\n'.join(parts)[:limit_chars]


def deterministic_narrative(conn, round_id: str, nbytes: int) -> str:
    parts = []
    for c in _select(conn, 'report_conclusions', ('id', 'ticker', 'conclusion', 'risks'),
                     'round_id=? ORDER BY id', (round_id,)):
        parts.append(f"结论[{c.get('id')}] {c.get('ticker')}: {_clip(c.get('conclusion'), 300)}")
        if c.get('risks'):
            parts.append(f"风险: {_clip(c['risks'], 160)}")
    for r in _select(conn, 'reflection_summary', ('lessons_learned',), 'round_id=? ORDER BY id', (round_id,)):
        if r.get('lessons_learned'):
            parts.append(f"经验: {_clip(r['lessons_learned'], 200)}")
    return _clip('\n'.join(parts), nbytes)


def validate_narrative(narrative: str, facts: dict, cap: int) -> Optional[str]:
    """Reason for rejection, or None when the narrative is acceptable."""
    if not isinstance(narrative, str) or not narrative.strip():
        return 'empty'
    if len(narrative.encode('utf-8')) > cap:
        return 'oversized'
    invented = set(_ANY_ID.findall(narrative)) - _known_ids(facts)
    if invented:
        return 'invented_ids:' + ','.join(sorted(invented)[:3])
    _, tickers = _required(facts)
    missing = [t for t in tickers if t not in narrative]
    if missing:
        return 'missing_tickers:' + ','.join(sorted(missing)[:3])
    return None


def compose_digest(conn, facts: dict, narrative: str, policy: str, importance: float = 0) -> tuple:
    block = facts_block(facts)
    text = block + ('\n叙述: ' + narrative if narrative else '')
    ids, _ = _required(facts)
    missing = [i for i in ids if i not in text]
    if missing:  # facts are verbatim, so this only guards future format edits
        raise ValueError(f'digest lost ids {missing[:3]}')
    lessons = '\n'.join(_clip(r['lessons_learned'], 400) for r in _select(
        conn, 'reflection_summary', ('lessons_learned',), 'round_id=? ORDER BY id', (facts['round_id'],))
        if r.get('lessons_learned'))
    counts = facts['counts']
    return (facts['round_id'], int(importance or 0), text,
            json.dumps(facts['decisions'], ensure_ascii=False, sort_keys=True),
            json.dumps(facts['predictions'], ensure_ascii=False, sort_keys=True),
            _clip(lessons, 1024), counts.get('documents', 0), counts.get('turns', 0), counts.get('events', 0),
            _now(), content_hash(facts), policy)


def save_digest(conn, row: tuple) -> bool:
    """Upsert; a deterministic digest never replaces an LLM one."""
    cursor = conn.execute(
        '''INSERT INTO round_digest(round_id,importance_score,digest_text,key_decisions,key_predictions,lessons,
        source_doc_count,source_turn_count,source_event_count,compacted_at,content_hash,policy)
        VALUES (?,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(round_id) DO UPDATE SET
        importance_score=excluded.importance_score, digest_text=excluded.digest_text,
        key_decisions=excluded.key_decisions, key_predictions=excluded.key_predictions,
        lessons=excluded.lessons, source_doc_count=excluded.source_doc_count,
        source_turn_count=excluded.source_turn_count, source_event_count=excluded.source_event_count,
        compacted_at=excluded.compacted_at, content_hash=excluded.content_hash, policy=excluded.policy
        WHERE round_digest.policy IS NOT ? OR excluded.policy=?''', (*row, LLM_POLICY, LLM_POLICY))
    return bool(cursor.rowcount)


def _ceiling(values: Dict[str, float], quantile: float) -> float:
    if not values:
        return float('inf')
    ranked = sorted(values.values())
    return ranked[min(len(ranked) - 1, int(max(0.0, min(1.0, quantile)) * (len(ranked) - 1)))]


def _undigested(conn, order: str, limit: int):
    return conn.execute(
        f'''SELECT v.round_id,v.value,v.importance,v.completed_day FROM round_value v
        JOIN research_rounds r ON r.id=v.round_id WHERE r.status IN ('completed','failed')
        AND NOT EXISTS(SELECT 1 FROM round_digest d WHERE d.round_id=v.round_id)
        ORDER BY v.value {order},v.round_id LIMIT ?''', (limit,)).fetchall()


def digest_backlog(conn, values: Dict[str, float], deadline: float, config: Optional[dict] = None,
                   *, include_all: bool = False) -> Dict[str, Any]:
    """Deterministic digests: low-value rounds now, the rest after the LLM grace period."""
    config = {**DEFAULTS, **(config or {})}
    report = {'digested': 0}
    if not _has_table(conn, 'round_value'):
        return report
    ensure_schema(conn)
    ceiling = _ceiling(values, float(config['digest_value_quantile']))
    grace = (datetime.now(timezone.utc) - timedelta(days=float(config['llm_digest_grace_days']))).strftime('%Y-%m-%d')
    limit = int(config['digest_rounds_per_step'])
    cap = int(config['deterministic_narrative_bytes'])
    for round_id, value, importance, day in _undigested(conn, 'ASC', limit * 20):
        if report['digested'] >= limit or (report['digested'] and time.monotonic() >= deadline):
            break
        if not include_all and value > ceiling and str(day or '') >= grace:
            continue  # reserved for an LLM narrative
        facts = round_facts(conn, round_id)
        if facts is None:
            continue
        row = compose_digest(conn, facts, deterministic_narrative(conn, round_id, cap), DIGEST_POLICY, importance)
        conn.execute('BEGIN IMMEDIATE')
        try:
            save_digest(conn, row)
            conn.commit()
        except BaseException:
            conn.rollback()
            raise
        report['digested'] += 1
    return report


# -------------------------------------------------------------------- insights
def _resolve(conn, insight_id: str) -> Optional[str]:
    """Current version of an insight across UPDATE/MERGE successors."""
    for _ in range(32):
        row = conn.execute('SELECT invalid_at,successor FROM distilled_insights WHERE id=?', (insight_id,)).fetchone()
        if row is None:
            return None
        if row[0] is None:
            return insight_id
        if not row[1]:
            return None
        insight_id = row[1]
    return None


def _insight_id(*parts) -> str:
    return 'insight_' + hashlib.sha256('\x1f'.join(map(str, parts)).encode('utf-8')).hexdigest()[:16]


def apply_operations(conn, topic: str, ops: Iterable[dict], batch_rounds: Iterable[str],
                     config: Optional[dict] = None, *, available_at: Optional[str] = None) -> Dict[str, int]:
    """Validate and apply incremental edits in the caller's transaction."""
    config = {**DEFAULTS, **(config or {})}
    batch = set(batch_rounds)
    now = _now()
    available_at = max(available_at or now, now)
    max_chars = int(config['insight_text_chars'])
    report = {'ADD': 0, 'UPDATE': 0, 'MERGE': 0, 'INVALIDATE': 0, 'rejected': 0}

    def active(insight_id):
        row = conn.execute('''SELECT id,scope_ticker,kind,text,evidence_rounds,helpful,harmful,exposures,version
            FROM distilled_insights WHERE id=? AND scope_topic=? AND invalid_at IS NULL''',
                           (insight_id, topic)).fetchone()
        return row

    def retire(row_id, status, successor=None, reason=None):
        text = conn.execute('SELECT text FROM distilled_insights WHERE id=?', (row_id,)).fetchone()[0]
        one_line = _clip(text.splitlines()[0] if text else '', 160)
        conn.execute('''UPDATE distilled_insights SET invalid_at=?,status=?,successor=?,reason=?,text=?,
            updated_at=? WHERE id=?''', (now, status, successor, reason, one_line, now, row_id))

    def insert(new_id, ticker, kind, text, evidence, helpful=0., harmful=0., exposures=0, version=1):
        conn.execute('''INSERT INTO distilled_insights(id,scope_topic,scope_ticker,kind,text,evidence_rounds,
            helpful,harmful,exposures,available_at,invalid_at,version,status,successor,reason,updated_at)
            VALUES (?,?,?,?,?,?,?,?,?,?,NULL,?,'active',NULL,NULL,?)''',
                     (new_id, topic, ticker, kind, text, json.dumps(sorted(evidence)[-50:]), helpful, harmful,
                      exposures, available_at, version, now))

    for op in ops if isinstance(ops, list) else []:
        kind_op = str((op or {}).get('op', '')).upper() if isinstance(op, dict) else ''
        text = str(op.get('text') or '').strip() if isinstance(op, dict) else ''
        evidence = {str(r) for r in (op.get('evidence_rounds') or [])} if isinstance(op, dict) else set()
        ok_text = 0 < len(text) <= max_chars and not (set(_ANY_ID.findall(text)) - batch)
        if kind_op == 'ADD' and ok_text and evidence and evidence <= batch:
            kind = op.get('kind') if op.get('kind') in ('thesis', 'rule') else 'rule'
            ticker = str(op['ticker']) if op.get('ticker') else None
            new_id = _insight_id(topic, ticker, text, now)
            if conn.execute('SELECT 1 FROM distilled_insights WHERE id=?', (new_id,)).fetchone() is None:
                insert(new_id, ticker, kind, text, evidence)
                report['ADD'] += 1
                continue
        elif kind_op == 'UPDATE' and ok_text and evidence <= batch:
            old = active(str(op.get('id')))
            if old is not None:
                new_id = _insight_id(old[0], text, now)
                retire(old[0], 'superseded', new_id)
                insert(new_id, old[1], old[2], text, set(json.loads(old[4])) | evidence,
                       old[5], old[6], old[7], old[8] + 1)
                report['UPDATE'] += 1
                continue
        elif kind_op == 'MERGE' and ok_text and evidence <= batch:
            ids = list(dict.fromkeys(str(i) for i in (op.get('ids') or [])))
            rows = [active(i) for i in ids]
            if len(ids) >= 2 and all(rows):
                new_id = _insight_id(*ids, text, now)
                merged = set(evidence)
                for row in rows:
                    merged |= set(json.loads(row[4]))
                    retire(row[0], 'merged', new_id)
                tickers = {row[1] for row in rows}
                insert(new_id, tickers.pop() if len(tickers) == 1 else None, rows[0][2], text, merged,
                       sum(r[5] for r in rows), sum(r[6] for r in rows), sum(r[7] for r in rows),
                       max(r[8] for r in rows) + 1)
                report['MERGE'] += 1
                continue
        elif kind_op == 'INVALIDATE':
            old = active(str(op.get('id')))
            if old is not None:
                retire(old[0], 'invalidated', reason=_clip(str(op.get('reason') or ''), 200))
                report['INVALIDATE'] += 1
                continue
        report['rejected'] += 1
    enforce_insight_budget(conn, int(config['insight_max_bytes']))
    return report


def enforce_insight_budget(conn, max_bytes: int) -> int:
    """Fixed byte budget: retired one-liners go first, then the worst-scored."""
    cost = 'length(CAST(text AS BLOB))+length(evidence_rounds)+256'
    used = conn.execute(f'SELECT COALESCE(sum({cost}),0) FROM distilled_insights').fetchone()[0]
    removed = 0
    for sql in (f'SELECT id,{cost} FROM distilled_insights WHERE invalid_at IS NOT NULL ORDER BY invalid_at,id',
                f'SELECT id,{cost} FROM distilled_insights WHERE invalid_at IS NULL '
                'ORDER BY helpful-harmful,updated_at,id'):
        if used <= max_bytes:
            break
        for insight_id, size in conn.execute(sql).fetchall():
            if used <= max_bytes:
                break
            conn.execute('DELETE FROM distilled_insights WHERE id=?', (insight_id,))
            used -= size
            removed += 1
    return removed


def record_insight_exposure(db_path, round_id: Optional[str], prompt: str) -> int:
    """Remember which insights a round was shown; failures never affect research."""
    ids = sorted(set(_INSIGHT_ID.findall(prompt or '')))
    if not round_id or not ids:
        return 0
    try:
        conn = sqlite3.connect(db_path, timeout=.5)
    except sqlite3.Error:
        return 0
    try:
        if not _has_table(conn, 'insight_exposure'):
            return 0
        now = _now()
        conn.executemany('INSERT OR IGNORE INTO insight_exposure VALUES (?,?,?,0)',
                         [(round_id, i, now) for i in ids])
        conn.commit()
        return len(ids)
    except sqlite3.Error:
        return 0
    finally:
        conn.close()


def credit_outcomes(db_path, config: Optional[dict] = None) -> Dict[str, int]:
    """Deterministic helpful/harmful credit from realized prediction outcomes."""
    config = {**DEFAULTS, **(config or {})}
    report = {'rounds': 0, 'credited': 0, 'invalidated': 0}
    conn = sqlite3.connect(db_path, timeout=1)
    try:
        if not _has_table(conn, 'insight_exposure') or not _has_table(conn, 'price_predictions'):
            return report
        pending = conn.execute('SELECT DISTINCT round_id FROM insight_exposure WHERE credited=0').fetchall()
        now = _now()
        conn.execute('BEGIN IMMEDIATE')
        try:
            for (round_id,) in pending:
                status = conn.execute('SELECT status FROM research_rounds WHERE id=?', (round_id,)).fetchone()
                if not status or status[0] not in ('completed', 'failed'):
                    continue
                predictions = conn.execute('SELECT status,result FROM price_predictions WHERE round_id=?',
                                           (round_id,)).fetchall()
                if any(s not in SETTLED for s, _ in predictions):
                    continue
                results = [str(r or '') for s, r in predictions if s == 'validated']
                correct = sum(r == 'correct' for r in results)
                wrong = sum(r in ('wrong', 'incorrect') for r in results)
                partial = sum(r == 'partial' for r in results)
                report['rounds'] += 1
                if not (correct or wrong or partial):
                    conn.execute('UPDATE insight_exposure SET credited=2 WHERE round_id=?', (round_id,))
                    continue
                helpful, harmful = ((1., 0.) if correct and not (wrong or partial)
                                    else (0., 1.) if wrong and not (correct or partial) else (.5, .5))
                for (insight_id,) in conn.execute('SELECT insight_id FROM insight_exposure WHERE round_id=? '
                                                  'AND credited=0', (round_id,)).fetchall():
                    target = _resolve(conn, insight_id)
                    if target:
                        conn.execute('UPDATE distilled_insights SET helpful=helpful+?,harmful=harmful+?,'
                                     'exposures=exposures+1,updated_at=? WHERE id=?',
                                     (helpful, harmful, now, target))
                        report['credited'] += 1
                conn.execute('UPDATE insight_exposure SET credited=1 WHERE round_id=?', (round_id,))
            report['invalidated'] = conn.execute(
                '''UPDATE distilled_insights SET invalid_at=?,status='invalidated_by_outcome',updated_at=?
                WHERE invalid_at IS NULL AND harmful-helpful>=? AND exposures>=?''',
                (now, now, float(config['insight_invalidate_margin']),
                 int(config['insight_invalidate_exposures']))).rowcount
            if _has_table(conn, 'round_value'):
                credit: Dict[str, float] = {}
                for evidence, net in conn.execute('SELECT evidence_rounds,helpful-harmful FROM distilled_insights '
                                                  'WHERE invalid_at IS NULL AND helpful-harmful>0'):
                    rounds = json.loads(evidence)
                    for r in rounds:
                        credit[r] = credit.get(r, 0.) + net / max(1, len(rounds))
                conn.execute('UPDATE round_value SET insight_credit=0 WHERE insight_credit<>0')
                conn.executemany('UPDATE round_value SET insight_credit=? WHERE round_id=?',
                                 [(v, r) for r, v in credit.items()])
            conn.commit()
        except BaseException:
            conn.rollback()
            raise
    finally:
        conn.close()
    return report


async def retrieve_insights(conn, query: str, terms: List[str], cutoff: str, limit: int) -> List[str]:
    """Point-in-time insight lines for an open aiosqlite connection."""
    async with conn.execute("SELECT 1 FROM sqlite_master WHERE name='distilled_insights'") as cur:
        if not await cur.fetchone():
            return []
    conditions = ''.join(' OR instr(lower(text),lower(?))>0' for _ in terms)
    async with conn.execute(
            f'''SELECT id,scope_topic,scope_ticker,text,helpful,harmful,evidence_rounds,available_at
            FROM distilled_insights WHERE available_at<=? AND (invalid_at IS NULL OR invalid_at>?)
            AND (scope_topic=?{conditions}) LIMIT 500''', (cutoff, cutoff, query, *terms)) as cur:
        rows = await cur.fetchall()
    ranked = sorted(rows, key=lambda r: (r[4] - r[5], (r[1] == query) * 100
                                         + sum(t.casefold() in r[3].casefold() for t in terms), r[7]),
                    reverse=True)
    return [f"[{r[0]}] {r[3]} | 标的={r[2] or '-'} | helpful={r[4]:g} harmful={r[5]:g}"
            f" | 证据轮次={len(json.loads(r[6]))} | 可获得时间={r[7]}" for r in ranked[:max(0, limit)]]


# ---------------------------------------------------------------- sleep worker
DIGEST_SYSTEM = (
    '你是投资研究记忆的提炼器。只根据给定材料写一段中文叙述，说明关键论点、分歧、依赖的证据和做出该决策的原因。'
    '不得编造任何编号、价格或结论；必须提到事实块中出现的每个决策/预测标的代码。'
    '只输出 JSON：{"narrative": "..."}')
QA_SYSTEM = (
    '你是摘要质检员。根据原始材料提出最多3个关键问题（决策原因、主要风险、证据），判断摘要能否回答。'
    '只输出 JSON：{"items": [{"question": "...", "answered": true}]}')
INSIGHT_SYSTEM = (
    '你维护一个投资研究规律库。根据新的轮次摘要（含已实现的预测结果），对现有规律只做增量编辑，禁止整体重写。'
    '允许的操作：ADD{kind:thesis|rule,text,ticker?,evidence_rounds[]}、UPDATE{id,text,evidence_rounds[]}、'
    'MERGE{ids[],text,evidence_rounds[]}、INVALIDATE{id,reason}。evidence_rounds 只能使用给定摘要的轮次ID；'
    '每条规律不超过200字，必须可被后续结果证伪。没有值得记录的内容就返回空列表。'
    '只输出 JSON：{"ops": [...]}')


def _json(raw: str) -> dict:
    text = str(raw or '').strip()
    if text.startswith('```'):
        text = text.strip('`').split('\n', 1)[-1]
    start, end = text.find('{'), text.rfind('}')
    value = json.loads(text[start:end + 1]) if start >= 0 and end > start else {}
    return value if isinstance(value, dict) else {}


class Distiller:
    """LLM work for the sleep path, bounded by calls, time and the daily token budget."""

    def __init__(self, db_path, config: Optional[dict] = None, *, llm=None,
                 budget_ok: Optional[Callable[[], bool]] = None):
        self.db_path = Path(db_path)
        self.config = {**DEFAULTS, **(config or {})}
        self.llm = llm
        self.budget_ok = budget_ok or (lambda: True)

    def _connect(self):
        # Used sequentially from the loop and worker threads, never concurrently.
        conn = sqlite3.connect(self.db_path, timeout=1, check_same_thread=False)
        ensure_schema(conn)
        return conn

    async def _call(self, system, user, deadline, max_tokens):
        remaining = deadline - time.monotonic()
        if remaining < 5:
            raise TimeoutError('distillation budget exhausted')
        return await asyncio.wait_for(
            self.llm.chat(system, user, temperature=.2, max_tokens=max_tokens, use_cache=False, json_output=True),
            timeout=min(remaining, float(self.config['llm_call_timeout_seconds'])))

    def _can_call(self, calls, deadline) -> bool:
        return (self.llm is not None and calls < int(self.config['max_llm_calls_per_cycle'])
                and time.monotonic() < deadline - 5 and self.budget_ok())

    async def run(self, *, budget_seconds: float = 60.0) -> Dict[str, Any]:
        deadline = time.monotonic() + max(1.0, budget_seconds)
        report = {'llm_digests': 0, 'fallback_digests': 0, 'rejected': 0, 'qa': [], 'llm_calls': 0,
                  'insight_ops': {}}
        conn = await asyncio.to_thread(self._connect)
        try:
            if not _has_table(conn, 'round_value'):
                return report
            if self.llm is None:
                # No model configured: nothing may wait forever for one.
                values = dict(conn.execute('SELECT round_id,value FROM round_value'))
                found = await asyncio.to_thread(digest_backlog, conn, values, deadline, self.config,
                                                include_all=True)
                report['fallback_digests'] += found['digested']
                return report
            await self._digest_rounds(conn, deadline, report)
            await self._consolidate(conn, deadline, report)
        finally:
            conn.close()
        return report

    async def _digest_rounds(self, conn, deadline, report):
        values = dict(conn.execute('SELECT round_id,value FROM round_value'))
        ceiling = _ceiling(values, float(self.config['digest_value_quantile']))
        cap = int(self.config['digest_narrative_bytes'])
        for round_id, value, importance, _ in _undigested(conn, 'DESC', 50):
            if value <= ceiling or not self._can_call(report['llm_calls'], deadline):
                break
            facts = round_facts(conn, round_id)
            if facts is None:
                continue
            raw = raw_material(conn, round_id)
            narrative, policy = None, LLM_POLICY
            try:
                report['llm_calls'] += 1
                answer = _json(await self._call(DIGEST_SYSTEM, f'【事实块】\n{facts_block(facts)}\n\n【原始材料】\n{raw}',
                                                deadline, 1200))
                narrative = answer.get('narrative')
                problem = validate_narrative(narrative, facts, cap)
            except Exception as exc:
                problem = f'llm_error:{type(exc).__name__}'
            if problem:
                logger.info('DISTILL_DIGEST_REJECTED round=%s reason=%s', round_id, problem)
                report['rejected'] += 1
                narrative = deterministic_narrative(conn, round_id, int(self.config['deterministic_narrative_bytes']))
                policy = DIGEST_POLICY
            row = compose_digest(conn, facts, narrative, policy, importance)
            conn.execute('BEGIN IMMEDIATE')
            try:
                save_digest(conn, row)
                conn.commit()
            except BaseException:
                conn.rollback()
                raise
            report['llm_digests' if policy == LLM_POLICY else 'fallback_digests'] += 1
            if (policy == LLM_POLICY and int(row[10][:8], 16) % 1000 < float(self.config['qa_sample_ratio']) * 1000
                    and self._can_call(report['llm_calls'], deadline)):
                try:
                    report['llm_calls'] += 1
                    items = _json(await self._call(QA_SYSTEM, f'【原始材料】\n{raw}\n\n【摘要】\n{row[2]}',
                                                   deadline, 600)).get('items') or []
                    score = (sum(bool(i.get('answered')) for i in items if isinstance(i, dict)), len(items))
                    logger.info('DISTILL_QA round=%s answered=%s/%s', round_id, *score)
                    report['qa'].append((round_id, *score))
                except Exception as exc:
                    logger.info('DISTILL_QA round=%s unavailable: %s', round_id, type(exc).__name__)

    async def _consolidate(self, conn, deadline, report):
        minimum = int(self.config['insight_min_rounds'])
        settled = ','.join(f"'{s}'" for s in SETTLED)
        while self._can_call(report['llm_calls'], deadline):
            found = conn.execute(
                f'''SELECT r.base_topic,count(*) FROM round_digest d JOIN research_rounds r ON r.id=d.round_id
                WHERE NOT EXISTS(SELECT 1 FROM insight_sources s WHERE s.round_id=d.round_id)
                AND NOT EXISTS(SELECT 1 FROM price_predictions p WHERE p.round_id=d.round_id
                               AND p.status NOT IN ({settled}))
                GROUP BY r.base_topic HAVING count(*)>=? ORDER BY count(*) DESC,r.base_topic LIMIT 1''',
                (minimum,)).fetchone() if _has_table(conn, 'price_predictions') else None
            if not found:
                return
            topic = found[0]
            batch = conn.execute(
                f'''SELECT d.round_id,d.digest_text,r.completed_at FROM round_digest d
                JOIN research_rounds r ON r.id=d.round_id WHERE r.base_topic=?
                AND NOT EXISTS(SELECT 1 FROM insight_sources s WHERE s.round_id=d.round_id)
                AND NOT EXISTS(SELECT 1 FROM price_predictions p WHERE p.round_id=d.round_id
                               AND p.status NOT IN ({settled}))
                ORDER BY r.completed_at DESC LIMIT ?''', (topic, int(self.config['insight_batch_rounds']))).fetchall()
            existing = conn.execute(
                '''SELECT id,scope_ticker,kind,text,helpful,harmful FROM distilled_insights
                WHERE scope_topic=? AND invalid_at IS NULL ORDER BY helpful-harmful DESC LIMIT 30''',
                (topic,)).fetchall()
            current = '\n'.join(f'[{i}] ({k}, 标的={t or "-"}, helpful={h:g}, harmful={x:g}) {txt}'
                                for i, t, k, txt, h, x in existing) or '（暂无）'
            digests = '\n\n'.join(f'【轮次 {r}】\n{_clip(text, 2500)}' for r, text, _ in batch)
            ops = []
            try:
                report['llm_calls'] += 1
                ops = _json(await self._call(INSIGHT_SYSTEM, f'议题：{topic}\n\n【现有规律】\n{current}\n\n'
                                             f'【新摘要】\n{digests}', deadline, 1500)).get('ops') or []
            except Exception as exc:
                logger.info('DISTILL_INSIGHTS topic=%s unavailable: %s', topic, type(exc).__name__)
                return  # sources stay unconsumed for the next cycle
            conn.execute('BEGIN IMMEDIATE')
            try:
                applied = apply_operations(conn, topic, ops, [r for r, _, _ in batch], self.config)
                now = _now()
                conn.executemany('INSERT OR IGNORE INTO insight_sources VALUES (?,?)', [(r, now) for r, _, _ in batch])
                conn.commit()
            except BaseException:
                conn.rollback()
                raise
            logger.info('DISTILL_INSIGHTS topic=%s rounds=%s %s', topic, len(batch), applied)
            for key, count in applied.items():
                report['insight_ops'][key] = report['insight_ops'].get(key, 0) + count
