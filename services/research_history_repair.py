"""Audited repairs of derived research records. Never write financial or archive tables."""
from __future__ import annotations

from collections import Counter
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime, time, timedelta, timezone
import json
import math
from pathlib import Path
import sqlite3

from ..domain.portfolio.quote_freshness import MARKET_ZONE
from ..domain.research.prediction_policy import normalize_prediction_price_targets
from .bounded_memory import episode_stub
from .storage_archive import ArchiveForgotten, ArchiveStore, consistent_backup


VERSION = 'research_integrity_v1'
KEYS = {'price_predictions': ('id',), 'prediction_validation_attempts': ('prediction_id',),
        'research_memories': ('round_id', 'source_hash')}
DAILY_AMBIGUITY = {'prediction_entry_session_ambiguous', 'prediction_same_bar_ambiguous'}
CLEAR_GRADE = dict(result='unknown', validated_at=None, accuracy_score=None, actual_hit_price=None,
                   actual_hit_type=None, actual_hit_date=None, actual_return=None,
                   min_price_reached=None, max_price_reached=None)


@dataclass
class Correction:
    table: str
    key: tuple
    before: dict
    after: dict
    reason: str
    evidence: dict


def encoded(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':'), allow_nan=False)


def local(value):
    stamp = datetime.fromisoformat(value.replace('Z', '+00:00'))
    return stamp.astimezone(MARKET_ZONE).replace(tzinfo=None) if stamp.tzinfo else stamp


def certified_no_hit(row, event):
    """Only a complete, unadjusted, exchange-calendar window can certify a legacy miss."""
    try:
        start = max(local(row['predicted_at']), local(row['entry_date'] or row['predicted_at']))
        end = start + timedelta(days=row['expected_days'])
        if (event['version'] not in ('feedback_session_window_v2', 'feedback_session_window_v3')
                or local(event['start']) != start or local(event['end']) != end
                or event['prediction_id'] != row['id'] or event['result'] != row['result']):
            return False
        calendar = {day['trade_date']: day for day in event['calendar']}
        expected = set()
        for offset in range((end.date() - start.date()).days + 1):
            day = start.date() + timedelta(days=offset)
            info = calendar[day.isoformat()]
            if info['source_kind'] != 'exchange_calendar' or info['is_open'] not in (0, 1):
                return False
            if info['is_open']:
                opened, closed = datetime.combine(day, time(9, 30)), datetime.combine(day, time(15))
                if opened < start < closed or opened < end < closed:
                    return False
                if opened >= start and closed <= end:
                    expected.add(day.isoformat())
        bars = event['bars']
        low, high = sorted((row['target_price'], row['stop_loss']))
        if not low < row['current_price'] < high or not expected or len(bars) != len(expected):
            return False
        if {b['date'] for b in bars} != expected or event['endpoint_date'] != max(expected):
            return False
        if not all(b['adjustment'] == 'raw' and low < b['low'] <= min(b['open'], b['close'])
                   and max(b['open'], b['close']) <= b['high'] < high for b in bars):
            return False
        endpoint = next(b['close'] for b in bars if b['date'] == max(expected))
        return (row['actual_hit_date'] == max(expected) and row['actual_hit_price'] == endpoint
                and math.isclose(row['actual_return'], endpoint / row['current_price'] - 1, abs_tol=1e-8))
    except (ValueError, KeyError, TypeError, OverflowError, ZeroDivisionError):
        return False


def prediction_corrections(conn, repaired):
    corrections = []
    reanchored = set()

    def add(row, changes, reason, evidence):
        previous = dict(row)
        changes = {key: value for key, value in changes.items() if previous.get(key) != value}
        if changes:
            corrections.append(Correction('price_predictions', (row['id'],), {k: previous.get(k) for k in changes},
                                          changes, reason, evidence))

    def attempt_change(key, changes, reason):
        attempt = conn.execute('SELECT * FROM prediction_validation_attempts WHERE prediction_id=?', (key,)).fetchone()
        if attempt:
            if changes is None:  # Archive the superseded attempt and restart backoff with the new barriers.
                corrections.append(Correction('prediction_validation_attempts', (key,), dict(attempt), {}, reason, {}))
            else:
                corrections.append(Correction('prediction_validation_attempts', (key,), {k: attempt[k] for k in changes},
                                              changes, reason, {}))

    anchored = conn.execute('''SELECT p.*, i.id AS intent_id,i.strategy_stop_loss_pct AS contract_stop,
        i.strategy_take_profit_pct AS contract_take,e.id AS anchor_event
        FROM price_predictions p JOIN execution_intents i ON i.round_id=p.round_id AND i.ticker=p.ticker
        AND i.decision_id=p.decision_id AND i.direction IN ('long','buy')
        JOIN round_events e ON e.round_id=p.round_id AND e.event_type='PredictionQuoteAnchored'
        AND CASE WHEN e.event_type='PredictionQuoteAnchored' THEN
            json_extract(e.payload_json,'$.prediction_id')=p.id AND json_extract(e.payload_json,'$.intent_id')=i.id
            AND json_type(e.payload_json,'$.input_unit') IS NULL END
        WHERE p.direction IN ('long','buy') AND p.current_price>0 AND p.status IN ('pending','validated')
        AND i.strategy_stop_loss_pct IS NOT NULL AND i.strategy_take_profit_pct IS NOT NULL''').fetchall()
    counts = Counter(row['id'] for row in anchored)
    for row in anchored:
        key = ('price_predictions', (row['id'],))
        if counts[row['id']] != 1 or key in repaired:
            continue
        take, stop = normalize_prediction_price_targets(decision=row['direction'], entry_price=row['current_price'],
            target_price=0, stop_loss=0, unit='fraction', contract_take=row['contract_take'], contract_stop=row['contract_stop'])
        evidence = {k: row[k] for k in ('anchor_event', 'intent_id', 'current_price', 'contract_take', 'contract_stop')}
        if (take, stop) == (row['target_price'], row['stop_loss']):
            add(row, {'target_unit': 'price'}, 'execution_contract_units', evidence)
            continue
        changes = dict(target_price=take, stop_loss=stop, target_unit='price')
        if row['status'] == 'validated':
            changes.update(status='pending', **CLEAR_GRADE)
        add(row, changes, 'execution_contract_barriers', evidence)
        reanchored.add(row['id'])
        attempt_change(row['id'], None, 'superseded_barriers')

    for row in conn.execute("SELECT * FROM price_predictions WHERE status='validated' AND result='unknown' "
                            "AND direction IN ('long','short','buy','sell')"):
        if row['id'] in reanchored or ('price_predictions', (row['id'],)) in repaired:
            continue
        events = conn.execute("SELECT id,payload_json FROM round_events WHERE round_id=? "
                              "AND event_type='PredictionValidationWindowApplied' "
                              "AND CASE WHEN event_type='PredictionValidationWindowApplied' THEN "
                              "json_extract(payload_json,'$.prediction_id') END=?", (row['round_id'], row['id'])).fetchall()
        evidence = {'window_event_ids': [e[0] for e in events]}
        if len(events) == 1 and certified_no_hit(row, json.loads(events[0][1])):
            add(row, dict(result='no_hit', actual_hit_type='expired_no_barrier', accuracy_score=0),
                'verified_expiry', evidence)
        else:
            add(row, dict(status='unjudgeable', accuracy_score=None), 'legacy_window_not_provable', evidence)
            attempt_change(row['id'], dict(disposition='unjudgeable', last_error='legacy_window_not_provable',
                                           next_attempt_at=None), 'legacy_window_not_provable')

    for row in conn.execute("SELECT p.*,a.last_error FROM price_predictions p JOIN prediction_validation_attempts a "
            "ON a.prediction_id=p.id WHERE p.status='pending' AND a.disposition='retry_wait' AND "
            "a.last_error IN ('prediction_entry_session_ambiguous','prediction_same_bar_ambiguous',"
            "'prediction_expiry_evidence_incomplete')"):
        if row['id'] in reanchored or ('price_predictions', (row['id'],)) in repaired:
            continue
        error = row['last_error']
        if error not in DAILY_AMBIGUITY:
            # The old expiry code also covered a missing *full* session. Only an
            # actual partial exchange session requires finer-grained prices.
            from .exchange_calendar import load_exchange_calendar
            end = max(local(row['entry_date'] or row['predicted_at']), local(row['predicted_at'])) + timedelta(days=row['expected_days'])
            try:
                opened = load_exchange_calendar(end.year).sessions[end.date().isoformat()]
            except (KeyError, OSError, ValueError):
                continue
            if not opened or not time(9, 30) < end.time() < time(15):
                continue
        add(row, dict(status='unjudgeable', accuracy_score=None), 'daily_resolution_insufficient', {'last_error': error})
        attempt_change(row['id'], dict(disposition='unjudgeable', next_attempt_at=None), 'daily_resolution_insufficient')
    return corrections


def plan(conn):
    # A manual re-adjudication after this migration supersedes our audit. Do
    # not reopen the same record on a subsequent startup or import.
    repaired = set()
    if conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='research_integrity_repairs'").fetchone():
        repaired = {(row[0], tuple(json.loads(row[1]))) for row in conn.execute(
            'SELECT relation,record_key FROM research_integrity_repairs WHERE version=?', (VERSION,))}
    corrections = prediction_corrections(conn, repaired)
    for row in conn.execute("SELECT * FROM research_memories WHERE status='completed' "
            "AND json_extract(memory_json,'$.outcome')='failure'"):
        if ('research_memories', (row['round_id'], row['source_hash'])) in repaired:
            continue
        stub = json.loads(row['memory_json'])
        locator = stub['locator']
        try:
            full = ArchiveStore.read(locator)['memory']
        except ArchiveForgotten:
            # Legitimately forgotten outcomes cannot be inferred from today's round.
            new = {**stub, 'outcome': 'uncertain', 'search_hints': []}
            reason = 'completed_memory_archive_forgotten'
        else:
            if (full['round_id'], full['source_hash'], full['status']) != (row['round_id'], row['source_hash'], 'completed'):
                raise ValueError(f"Memory archive identity mismatch: {row['round_id']}")
            new = episode_stub(full, locator, row['available_at'])
            reason = 'completed_memory_reclassified'
        corrections.append(Correction('research_memories', (row['round_id'], row['source_hash']),
            {'memory_json': row['memory_json']}, {'memory_json': encoded(new)}, reason, {'revision': locator['revision']}))
    return corrections


def repair_history(path, *, apply=False, backup_dir=None):
    """Online, optimistic maintenance: read one snapshot, verify touched rows under the writer lock.

    Only the three derived tables in KEYS can change. No archives are rewritten.
    The standalone maintenance entry and startup both use this idempotent function.
    """
    path = Path(path).resolve()
    mode = 'rw' if apply else 'ro'
    with closing(sqlite3.connect(path.as_uri() + '?mode=' + mode, uri=True, timeout=10)) as conn, conn:
        conn.row_factory = sqlite3.Row
        conn.execute('BEGIN')
        revision = conn.execute('PRAGMA data_version').fetchone()[0]
        corrections = plan(conn)
        result = {'version': VERSION, 'applied': False, 'changes': dict(Counter(c.reason for c in corrections)),
                  'by_table': {table: dict(Counter(c.reason for c in corrections if c.table == table)) for table in KEYS}}
        if not apply or not corrections:
            return result
        conn.commit()
        stamp = datetime.now(timezone.utc)
        backup = Path(backup_dir or path.parent / 'storage_backups') / f'{path.stem}_{VERSION}_{stamp:%Y%m%dT%H%M%S%fZ}.db'
        consistent_backup(path, backup)
        conn.execute('BEGIN IMMEDIATE')
        if conn.execute('PRAGMA data_version').fetchone()[0] != revision:
            raise RuntimeError('Database changed during repair: retry from a new snapshot')
        if 'target_unit' not in {r['name'] for r in conn.execute('PRAGMA table_info(price_predictions)')}:
            conn.execute('ALTER TABLE price_predictions ADD COLUMN target_unit TEXT')
        conn.execute('''CREATE TABLE IF NOT EXISTS research_integrity_repairs(version TEXT, relation TEXT,
            record_key TEXT, reason TEXT, before_json TEXT NOT NULL, after_json TEXT NOT NULL,
            evidence_json TEXT NOT NULL, repaired_at TEXT NOT NULL,
            PRIMARY KEY(version,relation,record_key,reason)) WITHOUT ROWID''')
        for c in corrections:
            where = ' AND '.join(k + '=?' for k in KEYS[c.table])
            current = conn.execute(f'SELECT * FROM {c.table} WHERE {where}', c.key).fetchone()
            if not current or any(current[k] != v for k, v in c.before.items()):
                raise RuntimeError(f'{c.table} changed during repair: retry from a new snapshot')
            if c.table == 'price_predictions' and c.reason == 'execution_contract_barriers':
                if current['current_price'] != c.evidence['current_price']:
                    raise RuntimeError('Prediction anchor changed during repair')
                if current['status'] == 'validated' and c.after.get('status') != 'pending':
                    raise RuntimeError('Prediction settled during repair: retry')
            if c.after:
                assignments = ', '.join(k + '=?' for k in c.after)
                conn.execute(f'UPDATE {c.table} SET {assignments} WHERE {where}', (*c.after.values(), *c.key))
            elif c.table == 'prediction_validation_attempts':
                conn.execute(f'DELETE FROM {c.table} WHERE {where}', c.key)
            else:
                raise ValueError('Refusing to delete a source record')
            conn.execute('INSERT INTO research_integrity_repairs VALUES (?,?,?,?,?,?,?,?)',
                (VERSION, c.table, encoded(c.key), c.reason, encoded(c.before), encoded(c.after),
                 encoded(c.evidence), stamp.isoformat()))
    return {**result, 'applied': True, 'backup': str(backup)}
