"""Capacity-driven metabolism for the fixed-budget research stores.

Capacity never grows. While a store sits above its target watermark the
lowest-value material is distilled to a skeleton or forgotten, so whatever
remains inside the fixed budget gets more essential over time:

* closed rounds first get an L1 digest (``distiller``); raw text is only
  forgotten for rounds that have one;
* value V(round) = (1 + importance + 10*insight_credit + 5*log1p(hits))
  * 0.5**(age/half_life) + L, ranked lowest first (GDSF value with aging; L is
  the inflation value of the last forgotten round, FinMem/MemoryOS decay);
* hot audit payloads of closed rounds become hash-verified skeletons;
* unlinked search snippets are deleted, leaving a compact fingerprint so the
  crawler's de-duplication keeps working;
* bodies of linked documents are cleared once every linked round is old, low
  value, digested and unprotected (id, URL, title, hash and lineage stay);
  later the rows themselves (with their lineage edges) are forgotten, leaving
  fingerprints and the forgotten ids in the ledger;
* old committee parsed outputs are packed losslessly in-row;
* superseded archive revisions are released (Mem0/Zep supersession), raw cold
  text of low-value digested rounds is forgotten behind tombstones, and payload
  batches are compacted like an LSM tree once most members are dead.

Decision and conclusion records are frozen: no rule deletes or rewrites
``FROZEN_TABLES``. ``ProtectionPolicy`` still guards every round (pending
predictions, live positions, explicit pins and dependencies). ``observe`` mode
only writes ``forget_ledger`` rows with status ``planned``.
"""
from __future__ import annotations

import hashlib
import json
import math
import os
import re
import sqlite3
import time
import zlib
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional

from .compressed_json import unpack_text
from .storage_archive import ArchiveForgotten, ArchiveStore, content_hash

# Never forgotten, never rewritten (owner decision, 2026-11-30).
FROZEN_TABLES = frozenset({
    'execution_intents', 'report_conclusions', 'proposals', 'decision_records',
    'committee_meetings', 'simulation_committee_outcomes', 'price_predictions',
})

# Large audit payloads whose decisive scalars/IDs survive in the skeleton.
# Execution and decision events (fills, rejections, quote anchors, committee
# decisions, predictions, proposals, identity proofs) are never compacted.
COMPACTABLE_EVENTS = frozenset({
    'EvidenceTimeContextPrepared', 'PredictionValidationWindowApplied',
    'SearchQueriesValidated', 'ResearchFulltextAcquired',
    'PreResearchPortfolioLifecycleReviewed', 'ResearchSourceUnavailable',
    'HistoricalMemoryLoaded',
})
KEY_EVENTS = frozenset({'CommitteeDecisionsRecorded', 'PolicySnapshotActivated', 'ExperimentPromoted'})
# JSON columns that ProtectionPolicy.document_reasons treats as document references.
DOCUMENT_JSON_TABLES = ('empirical_observations', 'experiment_events', 'policy_snapshots')

_REVISION = re.compile(r'[0-9a-f]{64}')
_ROUND_ID = re.compile(r'round_[0-9a-f]{32}')
# Only ids of this shape are ever deleted, so reference extraction is exact.
_DOC_ID = re.compile(r'doc_[0-9a-f]{12}')
_CONCLUSION_HEADER = re.compile(r'【历史结论 \d+】\(时间: [^)]*\)')

SCHEMA = (
    '''CREATE TABLE IF NOT EXISTS forget_ledger(
        rule TEXT NOT NULL, record_id TEXT NOT NULL, round_id TEXT,
        bytes INTEGER NOT NULL DEFAULT 0, value REAL, status TEXT NOT NULL,
        detail TEXT, at TEXT NOT NULL, PRIMARY KEY(rule, record_id)) WITHOUT ROWID''',
    'CREATE INDEX IF NOT EXISTS idx_forget_ledger_at ON forget_ledger(at)',
    '''CREATE TABLE IF NOT EXISTS round_value(
        round_id TEXT PRIMARY KEY, value REAL NOT NULL, importance REAL NOT NULL DEFAULT 0,
        base_l REAL NOT NULL DEFAULT 0, insight_credit REAL NOT NULL DEFAULT 0,
        completed_day TEXT, updated_at TEXT NOT NULL) WITHOUT ROWID''',
    'CREATE INDEX IF NOT EXISTS idx_round_value_value ON round_value(value)',
    '''CREATE TABLE IF NOT EXISTS memory_access(
        round_id TEXT PRIMARY KEY, hits INTEGER NOT NULL DEFAULT 0, last_at TEXT) WITHOUT ROWID''',
    '''CREATE TABLE IF NOT EXISTS document_fingerprints(
        fingerprint TEXT PRIMARY KEY, seen_at TEXT NOT NULL) WITHOUT ROWID''',
    'CREATE TABLE IF NOT EXISTS metabolism_state(key TEXT PRIMARY KEY, value TEXT) WITHOUT ROWID',
    '''CREATE TABLE IF NOT EXISTS metabolism_dirty_batches(
        batch_key TEXT NOT NULL, revision TEXT NOT NULL,
        PRIMARY KEY(batch_key, revision)) WITHOUT ROWID''',
)

DEFAULTS = {
    'mode': 'observe',
    'half_life_days': 30,
    'hot_compact_days': 14,
    'event_min_bytes': 2048,
    'text_min_bytes': 1024,
    'unlinked_document_days': 30,
    'document_fingerprint_days': 180,
    'revision_keep_per_day': 1,
    'archive_target_ratio': .60,
    'cold_forget_min_age_days': 30,
    'cold_rounds_per_step': 5,
    'hot_rounds_per_step': 20,
    'document_batch': 200,
    'document_body_days': 30,
    'document_body_value_quantile': .5,  # "low value": V at or below this quantile
    'document_body_rounds_per_step': 10,
    'document_body_batch': 2000,
    'batch_compact_dead_ratio': .5,
    'value_refresh_seconds': 900,
    'protected_recheck_days': 7,
    'superseded_batch': 2000,
    'pack_turns_batch': 2000,
    'document_forget_rounds_per_step': 10,
    'document_forget_batch': 2000,
    'superseded_interval_seconds': 60,
    'ledger_retention_days': 90,
    'scan_chunk_rows': 20000,
}


def ensure_schema(conn) -> None:
    for statement in SCHEMA:
        conn.execute(statement)
    conn.commit()


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _iso(value: datetime) -> str:
    return value.isoformat()


def _day(value: datetime) -> str:
    return value.strftime('%Y-%m-%d')


def _has_table(conn, name) -> bool:
    return conn.execute("SELECT 1 FROM sqlite_master WHERE name=?", (name,)).fetchone() is not None


def _columns(conn, table) -> set:
    return {row[1] for row in conn.execute(f'PRAGMA table_info("{table}")')}


def _octets() -> str:
    # octet_length reads only the record header (no overflow pages).
    return 'octet_length' if sqlite3.sqlite_version_info >= (3, 43, 0) else 'length'


def _digested(conn, column: str) -> str:
    """SQL: the round already has an L1 record (published memory or digest)."""
    layers = [t for t in ('research_memories', 'round_digest') if _has_table(conn, t)]
    return ' OR '.join(f'EXISTS(SELECT 1 FROM {t} x WHERE x.round_id={column})' for t in layers) or '0'


def _utf8(text: str) -> int:
    return len(text.encode('utf-8'))


def fingerprints(url: str | None, content_hash_value: str | None) -> List[str]:
    found = []
    if url:
        found.append('u:' + hashlib.sha256(str(url).encode('utf-8')).hexdigest()[:32])
    if content_hash_value:
        found.append('c:' + str(content_hash_value)[:32])
    return found


def skeleton(value: Any, depth: int = 0) -> Any:
    """Keep scalars, short strings and IDs; long text/series become hashes."""
    if value is None or isinstance(value, (bool, int, float)):
        return value
    if isinstance(value, str):
        if len(value) <= 256:
            return value
        return {'_sha256': hashlib.sha256(value.encode('utf-8')).hexdigest(), '_chars': len(value)}
    if isinstance(value, list):
        if len(value) <= 300 and all(
                v is None or isinstance(v, (bool, int, float)) or (isinstance(v, str) and len(v) <= 256)
                for v in value):
            return value
        summary = {'_items': len(value), '_sha256': content_hash(value)}
        ids = [item.get('id') for item in value if isinstance(item, dict) and item.get('id') is not None]
        if ids:
            summary['ids'] = ids[:300]
        return summary
    if isinstance(value, dict):
        if depth >= 3:
            return {'_keys': len(value), '_sha256': content_hash(value)}
        return {str(k): skeleton(v, depth + 1) for k, v in value.items()}
    return str(value)[:256]


def compact_event_payload(raw: str, *, at: str) -> Optional[str]:
    """Hash-verified skeleton of an audit payload, or None if not worth it."""
    try:
        value = json.loads(raw)
    except (TypeError, ValueError):
        return None
    if not isinstance(value, dict) or '_compacted' in value:
        return None
    body = skeleton(value)
    kept = json.dumps(body, ensure_ascii=False)
    # Document/round references keep protecting their targets after compaction.
    lost = sorted({ref for ref in _DOC_ID.findall(raw) + _ROUND_ID.findall(raw) if ref not in kept})
    if lost:
        body['_refs'] = lost
    body['_compacted'] = {'sha256': hashlib.sha256(raw.encode('utf-8')).hexdigest(),
                          'bytes': _utf8(raw), 'at': at, 'policy': 'skeleton_v1'}
    text = json.dumps(body, ensure_ascii=False, sort_keys=True, separators=(',', ':'))
    return text if _utf8(text) * 2 <= _utf8(raw) else None


def compact_text_marker(text: str, *, keep: Iterable[str] = ()) -> str:
    digest = hashlib.sha256(text.encode('utf-8')).hexdigest()
    lines = [line for line in keep if line]
    lines.append(f'[metabolized sha256={digest} chars={len(text)}]')
    return '\n'.join(lines)


def record_memory_access(db_path, round_ids: Iterable[str]) -> int:
    """Retrieval hits feed V; failures never affect the research round."""
    ids = sorted({str(r) for r in round_ids if r})
    if not ids:
        return 0
    try:
        conn = sqlite3.connect(db_path, timeout=.2)
    except sqlite3.Error:
        return 0
    try:
        if not _has_table(conn, 'memory_access'):
            return 0
        now = _iso(_now())
        conn.executemany('INSERT INTO memory_access VALUES (?,1,?) ON CONFLICT(round_id) '
                         'DO UPDATE SET hits=hits+1,last_at=excluded.last_at', [(r, now) for r in ids])
        conn.commit()
        return len(ids)
    except sqlite3.Error:
        return 0
    finally:
        conn.close()


def document_fingerprint_seen(conn, url: str | None, content_hash_value: str | None) -> bool:
    """True when a deleted low-value snippet with this URL/content was seen recently."""
    marks = fingerprints(url, content_hash_value)
    if not marks:
        return False
    try:
        return conn.execute(
            f'SELECT 1 FROM document_fingerprints WHERE fingerprint IN ({",".join("?" for _ in marks)}) LIMIT 1',
            marks).fetchone() is not None
    except sqlite3.OperationalError:
        return False


class MetabolismWorker:
    """One bounded metabolism step against both fixed-budget stores.

    Hot-table discovery is an incremental rowid scan kept in memory, so no step
    pays for a full scan of the multi-hundred-MB audit tables.
    """

    SCAN_SOURCES = (('round_events', 'payload_json'), ('meetings', 'discussion'),
                    ('reflection_summary', 'previous_conclusions'))

    def __init__(self, db_path, archive: ArchiveStore, config: Optional[Dict[str, Any]] = None,
                 *, wiki_root: Optional[Path] = None):
        self.db_path = Path(db_path)
        self.archive = archive
        self.config = {**DEFAULTS, **(config or {})}
        self.mode = 'enforce' if self.config.get('mode') == 'enforce' else 'observe'
        self.wiki_root = Path(wiki_root) if wiki_root else None
        self._size = _octets()
        self._cursor = {table: 0 for table, _ in self.SCAN_SOURCES}
        self._candidates: Dict[str, int] = {}
        # (table, round_id) -> rowids; these legacy tables have no round_id index.
        self._rows: Dict[tuple, List[int]] = {}
        self._doc_refs: set = set()
        # Per-record memo of archived references (records are immutable).
        self._ref_cache: Dict[tuple, frozenset] = {}
        self._superseded_due = 0.0
        self._superseded_pending = False
        self._key_rounds: set = set()
        self._doc_cursor = ('', '')
        self._wiki_cache = None
        # Text citations of document ids: tail cursors see every insert once; the
        # sweep re-reads rows rewritten in place. The set only ever grows (safe).
        self._cited: set = set()
        self._cite_tail: Dict[str, int] = {}
        self._cite_sweep: Optional[Dict[str, int]] = None
        self._cite_swept_at = 0.0

    # ------------------------------------------------------------------ state
    def _state(self, conn, key, default=None):
        row = conn.execute('SELECT value FROM metabolism_state WHERE key=?', (key,)).fetchone()
        return row[0] if row else default

    def _set_state(self, conn, key, value):
        conn.execute('INSERT OR REPLACE INTO metabolism_state VALUES (?,?)', (key, str(value)))

    def _ledger(self, conn, rule, record_id, *, round_id=None, bytes_=0, value=None,
                status=None, detail=None):
        status = status or ('done' if self.mode == 'enforce' else 'planned')
        conn.execute(
            '''INSERT INTO forget_ledger VALUES (?,?,?,?,?,?,?,?)
            ON CONFLICT(rule,record_id) DO UPDATE SET bytes=excluded.bytes, value=excluded.value,
            status=excluded.status, detail=excluded.detail, at=excluded.at''',
            (rule, str(record_id), round_id, int(bytes_), value, status,
             json.dumps(detail, ensure_ascii=False, sort_keys=True) if detail is not None else None,
             _iso(_now())))

    def _skip_ids(self, conn, *rules) -> set:
        recheck = _iso(_now() - timedelta(days=float(self.config['protected_recheck_days'])))
        statuses = ('done', 'planned') if self.mode == 'observe' else ('done',)
        found = set()
        for rule in rules:
            found.update(row[0] for row in conn.execute(
                f'''SELECT record_id FROM forget_ledger WHERE rule=? AND (status IN
                ({','.join('?' for _ in statuses)}) OR (status='protected' AND at>?))''',
                (rule, *statuses, recheck)))
        return found

    # ------------------------------------------------------------------- scan
    def scan(self, conn, deadline) -> bool:
        """Advance the incremental scan; True once every source is caught up."""
        chunk = max(100, int(self.config['scan_chunk_rows']))
        event_min = int(self.config['event_min_bytes'])
        text_min = int(self.config['text_min_bytes'])
        size = self._size
        for table, column in self.SCAN_SOURCES:
            if not _has_table(conn, table) or 'round_id' not in _columns(conn, table):
                continue
            top = conn.execute(f'SELECT COALESCE(max(rowid),0) FROM "{table}"').fetchone()[0]
            while self._cursor[table] < top:
                if time.monotonic() >= deadline:
                    return False
                low, high = self._cursor[table], self._cursor[table] + chunk
                if table == 'round_events':
                    for round_id, event_type, length, refs in conn.execute(
                            f'''SELECT round_id,event_type,{size}(payload_json),
                            CASE WHEN typeof(payload_json)='blob' OR instr(payload_json,'doc_')>0 THEN payload_json END
                            FROM round_events WHERE rowid>? AND rowid<=?''', (low, high)):
                        if isinstance(refs, bytes):
                            refs = unpack_text(refs)
                        if isinstance(refs, str):
                            self._doc_refs.update(_DOC_ID.findall(refs))
                        if event_type in KEY_EVENTS:
                            self._key_rounds.add(round_id)
                        elif event_type in COMPACTABLE_EVENTS and (length or 0) >= event_min:
                            self._candidates[round_id] = self._candidates.get(round_id, 0) + int(length)
                else:
                    for rowid, round_id, length in conn.execute(
                            f'''SELECT rowid,round_id,{size}("{column}") FROM "{table}" WHERE rowid>? AND rowid<=?
                            AND round_id IS NOT NULL AND {size}("{column}")>=?''', (low, high, text_min)):
                        self._candidates[round_id] = self._candidates.get(round_id, 0) + int(length)
                        self._rows.setdefault((table, round_id), []).append(rowid)
                # Never past the rows that exist: later inserts below `high` must be scanned.
                self._cursor[table] = min(high, top)
        return True

    # ------------------------------------------------------------------ value
    def refresh_values(self, conn) -> Dict[str, float]:
        """Bulk V for every closed round (cached in round_value)."""
        now = _now()
        half_life = max(1.0, float(self.config['half_life_days']))
        level = float(self._state(conn, 'inflation_l', 0) or 0)
        importance: Dict[str, float] = {}

        def add(round_ids, points):
            for round_id in round_ids:
                if round_id:
                    importance[round_id] = importance.get(round_id, 0) + points

        if _has_table(conn, 'price_predictions'):
            add((r[0] for r in conn.execute(
                "SELECT DISTINCT round_id FROM price_predictions WHERE status='validated' "
                "AND result='correct'")), 30)
        if _has_table(conn, 'execution_intents') and 'executed_at' in _columns(conn, 'execution_intents'):
            add((r[0] for r in conn.execute(
                'SELECT DISTINCT round_id FROM execution_intents WHERE executed_at IS NOT NULL')), 25)
        if _has_table(conn, 'committee_meetings') and 'outcome_code' in _columns(conn, 'committee_meetings'):
            add((r[0] for r in conn.execute(
                "SELECT DISTINCT round_id FROM committee_meetings WHERE outcome_code IS NOT NULL "
                "AND outcome_code NOT IN ('committee_cancelled','committee_incomplete')")), 15)
        if _has_table(conn, 'reflection_summary') and 'round_id' in _columns(conn, 'reflection_summary'):
            add((r[0] for r in conn.execute(
                f"SELECT DISTINCT round_id FROM reflection_summary WHERE {self._size}(lessons_learned)>0")), 15)
        add(self._key_rounds, 15)
        hits = dict(conn.execute('SELECT round_id,hits FROM memory_access'))
        existing = {row[0]: (row[1], row[2]) for row in conn.execute(
            'SELECT round_id,base_l,insight_credit FROM round_value')}
        values, rows = {}, []
        stamp = _iso(now)
        for round_id, completed_at in conn.execute(
                "SELECT id,completed_at FROM research_rounds WHERE status IN ('completed','failed') "
                "AND completed_at IS NOT NULL").fetchall():
            base_l, credit = existing.get(round_id, (level, 0.0))
            try:
                completed = datetime.fromisoformat(str(completed_at).replace('Z', '+00:00'))
                if completed.tzinfo is None:
                    completed = completed.replace(tzinfo=timezone.utc)
                age = max(0.0, (now - completed).total_seconds() / 86400)
            except ValueError:
                age = 0.0
            score = importance.get(round_id, 0) + 10 * float(credit or 0) + 5 * math.log1p(hits.get(round_id, 0))
            value = (1 + score) * 0.5 ** (age / half_life) + float(base_l or 0)
            values[round_id] = value
            rows.append((round_id, value, score, base_l, credit, str(completed_at)[:10], stamp))
        conn.execute('BEGIN IMMEDIATE')
        try:
            conn.executemany(
                '''INSERT INTO round_value VALUES (?,?,?,?,?,?,?) ON CONFLICT(round_id) DO UPDATE SET
                value=excluded.value, importance=excluded.importance, completed_day=excluded.completed_day,
                updated_at=excluded.updated_at''', rows)
            self._set_state(conn, 'values_refreshed_at', time.time())
            retention = _iso(now - timedelta(days=float(self.config['ledger_retention_days'])))
            conn.execute("DELETE FROM forget_ledger WHERE at<? AND status IN ('done','planned')", (retention,))
            keep = _iso(now - timedelta(days=float(self.config['document_fingerprint_days'])))
            conn.execute('DELETE FROM document_fingerprints WHERE seen_at<?', (keep,))
            conn.commit()
        except BaseException:
            conn.rollback()
            raise
        return values

    def _values(self, conn, force=False) -> Dict[str, float]:
        last = float(self._state(conn, 'values_refreshed_at', 0) or 0)
        if force or time.time() - last >= float(self.config['value_refresh_seconds']):
            return self.refresh_values(conn)
        return dict(conn.execute('SELECT round_id,value FROM round_value'))

    # ------------------------------------------------------------- protection
    def _round_reasons(self, round_id) -> List[str]:
        from .research_memory import ProtectionPolicy
        check = sqlite3.connect(self.db_path, timeout=.5)
        check.row_factory = sqlite3.Row
        try:
            return ProtectionPolicy(check).round_reasons(round_id)
        finally:
            check.close()

    # ------------------------------------------------------------- hot rules
    def _compact_hot_round(self, conn, round_id, cutoff_day) -> int:
        """Skeletonize one closed round's audit payloads. Returns bytes saved."""
        size = self._size
        at = _iso(_now())
        minimum = int(self.config['text_min_bytes'])
        updates = []  # (sql, params, saved)
        if _has_table(conn, 'round_events'):
            marks = ','.join('?' for _ in COMPACTABLE_EVENTS)
            for event_id, raw in conn.execute(
                    f'''SELECT id,payload_json FROM round_events WHERE round_id=? AND event_type IN ({marks})
                    AND {size}(payload_json)>=? AND substr(created_at,1,10)<?''',
                    (round_id, *sorted(COMPACTABLE_EVENTS), int(self.config['event_min_bytes']), cutoff_day)):
                text = unpack_text(raw)
                compacted = compact_event_payload(text, at=at)
                stored_bytes = len(raw) if isinstance(raw, bytes) else _utf8(raw)
                if compacted is not None and _utf8(compacted) < stored_bytes:
                    updates.append(('UPDATE round_events SET payload_json=? WHERE id=? AND payload_json=?',
                                    (compacted, event_id, raw), stored_bytes - _utf8(compacted)))
        meeting_rows = self._rows.get(('meetings', round_id), [])
        if meeting_rows:
            # Legacy duplicate of the committee record; decision/vote_details stay.
            for meeting_id, text in conn.execute(
                    f'''SELECT id,discussion FROM meetings WHERE rowid IN ({",".join("?" for _ in meeting_rows)})
                    AND round_id=? AND typeof(discussion)='text' AND {size}(discussion)>=?''', (*meeting_rows, round_id, minimum)):
                if text.startswith('[metabolized '):
                    continue
                marker = compact_text_marker(text)
                updates.append(('UPDATE meetings SET discussion=? WHERE id=? AND discussion=?',
                                (marker, meeting_id, text), _utf8(text) - _utf8(marker)))
        reflection_rows = self._rows.get(('reflection_summary', round_id), [])
        if reflection_rows:
            for row_id, text in conn.execute(
                    f'''SELECT id,previous_conclusions FROM reflection_summary
                    WHERE rowid IN ({",".join("?" for _ in reflection_rows)}) AND round_id=?
                    AND {size}(previous_conclusions)>=?''', (*reflection_rows, round_id, minimum)):
                if '[metabolized sha256=' in text:
                    continue
                # Redundant prompt copy of earlier report_conclusions: keep the
                # headers and any round references.
                keep = _CONCLUSION_HEADER.findall(text) + sorted(set(_ROUND_ID.findall(text)))
                marker = compact_text_marker(text, keep=keep)
                if _utf8(marker) * 2 <= _utf8(text):
                    updates.append(('UPDATE reflection_summary SET previous_conclusions=? '
                                    'WHERE id=? AND previous_conclusions=?',
                                    (marker, row_id, text), _utf8(text) - _utf8(marker)))
        saved = sum(max(0, u[2]) for u in updates)
        if self.mode == 'enforce' and updates:
            conn.execute('BEGIN IMMEDIATE')
            try:
                saved = 0
                for sql, params, gain in updates:
                    if conn.execute(sql, params).rowcount:
                        saved += max(0, gain)
                conn.commit()
            except BaseException:
                conn.rollback()
                raise
        return saved

    def rule_hot_rounds(self, conn, values, deadline) -> Dict[str, Any]:
        report = {'rounds': 0, 'bytes': 0, 'protected': 0}
        cutoff_day = _day(_now() - timedelta(days=float(self.config['hot_compact_days'])))
        skip = self._skip_ids(conn, 'hot_round', 'hot_round_protected')
        digested = _digested(conn, 'r.id')
        closed = dict(conn.execute(
            f'''SELECT r.id,r.completed_at FROM research_rounds r WHERE r.status IN ('completed','failed')
            AND ({digested})'''))
        order = sorted((r for r in self._candidates if r in closed and r not in skip
                        and str(closed[r] or '')[:10] < cutoff_day),
                       key=lambda r: (values.get(r, 0) / max(1, self._candidates[r]), r))
        report['candidates'] = len(order)
        for round_id in order:
            if report['rounds'] >= int(self.config['hot_rounds_per_step']) or time.monotonic() >= deadline:
                break
            reasons = self._round_reasons(round_id)
            if reasons:
                self._ledger(conn, 'hot_round_protected', round_id, round_id=round_id,
                             status='protected', detail=reasons)
                conn.commit()
                report['protected'] += 1
                continue
            saved = self._compact_hot_round(conn, round_id, cutoff_day)
            self._ledger(conn, 'hot_round', round_id, round_id=round_id, bytes_=saved,
                         value=values.get(round_id))
            conn.commit()
            if self.mode == 'enforce':
                self._candidates.pop(round_id, None)
                self._rows.pop(('meetings', round_id), None)
                self._rows.pop(('reflection_summary', round_id), None)
            report['rounds'] += 1
            report['bytes'] += saved
        return report

    def _referenced_documents(self, conn):
        """IDs/URLs that keep a document alive (bulk form of ProtectionPolicy)."""
        ids = set(self._doc_refs)
        for (table,) in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall():
            if table.startswith(('sqlite_', 'document_search', 'lineage_')) or table == 'documents':
                continue
            columns = _columns(conn, table)
            for column in ('source_document_id', 'document_id'):
                if column in columns:
                    ids.update(str(r[0]) for r in conn.execute(
                        f'SELECT DISTINCT "{column}" FROM "{table}" WHERE "{column}" IS NOT NULL'))
            if table in DOCUMENT_JSON_TABLES:
                for column in columns:
                    if column.endswith('_json'):
                        for (text,) in conn.execute(
                                f'''SELECT "{column}" FROM "{table}" WHERE instr("{column}",'doc_')>0'''):
                            ids.update(_DOC_ID.findall(str(text)))
        if _has_table(conn, 'storage_pins'):
            ids.update(str(r[0]) for r in conn.execute(
                "SELECT record_id FROM storage_pins WHERE kind='document'"))
        wiki = self._wiki_references()
        return None if wiki is None else (ids | wiki[0], wiki[1])

    def _wiki_references(self):
        """(ids, urls) cited by wiki source pages, None if any is unresolvable."""
        if self.wiki_root is None:
            return set(), set()
        signature = []
        sources = self.wiki_root / 'wiki' / 'sources'
        try:
            # Every page's stat: an edited page changes no directory mtime.
            with os.scandir(sources) as entries:
                signature.append(sorted((e.name, e.stat().st_mtime_ns, e.stat().st_size)
                                        for e in entries if e.name.endswith('.md')))
        except FileNotFoundError:
            signature.append(None)
        for tail in ('', '-wal'):
            try:
                stat = (self.wiki_root / '.archives' / f'source_pages.sqlite3{tail}').stat()
                signature.append((stat.st_mtime_ns, stat.st_size))
            except FileNotFoundError:
                signature.append(None)
        if self._wiki_cache is None or self._wiki_cache[0] != signature:
            from .research_memory import ProtectionPolicy
            policy = ProtectionPolicy.__new__(ProtectionPolicy)
            policy.wiki_root = self.wiki_root
            policy._wiki_unknown = False
            policy._wiki_references()
            self._wiki_cache = (signature, None if policy._wiki_unknown
                                else (set(policy._wiki_ids), set(policy._wiki_urls)))
        return self._wiki_cache[1]

    def _unlinked_where(self, conn) -> str:
        if _has_table(conn, 'lineage_document_id'):
            # Dimension keys exist for every linked document (superset: safe).
            linked = 'EXISTS(SELECT 1 FROM lineage_document_id x WHERE x.value=d.id)'
        elif _has_table(conn, 'round_documents'):
            linked = 'EXISTS(SELECT 1 FROM round_documents rd WHERE rd.document_id=d.id)'
        else:
            linked = '0'
        return f"COALESCE(d.round_id,'')='' AND substr(d.created_at,1,10)<? AND NOT {linked}"

    def rule_documents(self, conn, deadline, *, scan_complete: bool) -> Dict[str, Any]:
        report = {'documents': 0, 'bytes': 0}
        if not _has_table(conn, 'documents'):
            return report
        if not scan_complete:
            report['skipped'] = 'reference_scan_pending'
            return report
        today = 'observe:' + _day(_now())
        if self.mode == 'observe' and today in self._skip_ids(conn, 'documents_unlinked'):
            return report
        references = self._referenced_documents(conn)
        if references is None:
            report['skipped'] = 'unresolved_wiki_reference'
            return report
        ref_ids, ref_urls = references
        cutoff_day = _day(_now() - timedelta(days=float(self.config['unlinked_document_days'])))
        size = self._size
        where = self._unlinked_where(conn)
        cost = (f"COALESCE({size}(d.content),0)+COALESCE({size}(d.title),0)+COALESCE({size}(d.url),0)"
                + (f"+COALESCE({size}(d.embedding),0)" if 'embedding' in _columns(conn, 'documents') else ''))
        if self.mode == 'observe':
            count = total = 0
            for doc_id, url, nbytes in conn.execute(
                    f'SELECT d.id,d.url,{cost} FROM documents d WHERE {where}', (cutoff_day,)):
                if _DOC_ID.fullmatch(str(doc_id)) and str(doc_id) not in ref_ids and (url or '') not in ref_urls:
                    count += 1
                    total += int(nbytes or 0)
            self._ledger(conn, 'documents_unlinked', today, bytes_=total, detail={'documents': count})
            conn.commit()
            report.update(documents=count, bytes=total)
            return report
        batch = int(self.config['document_batch'])
        victims = []
        while len(victims) < batch and time.monotonic() < deadline:
            rows = conn.execute(
                f'''SELECT d.created_at,d.id,d.url,d.content_hash,{cost} FROM documents d WHERE {where}
                AND (d.created_at,d.id)>(?,?) ORDER BY d.created_at,d.id LIMIT ?''',
                (cutoff_day, *self._doc_cursor, batch * 5)).fetchall()
            if not rows:
                self._doc_cursor = ('', '')
                report['wrapped'] = True
                break
            self._doc_cursor = (rows[-1][0], rows[-1][1])
            victims.extend(r[1:] for r in rows if _DOC_ID.fullmatch(str(r[1]))
                           and str(r[1]) not in ref_ids and (r[2] or '') not in ref_urls)
        victims = victims[:batch]
        if not victims:
            return report
        # Cold copies first: a crash between leaves at worst an empty hot row.
        cold = []
        if _has_table(conn, 'archived_payloads'):
            for doc_id, *_ in victims:
                found = conn.execute("SELECT locator_json FROM archived_payloads WHERE kind='document' "
                                     "AND record_id=?", (str(doc_id),)).fetchone()
                if found:
                    locator = json.loads(found[0])
                    cold.append(('document', locator['key'], locator['revision']))
        if cold:
            self.archive.forget(cold, reason='unlinked_document')
        now = _iso(_now())
        conn.execute('BEGIN IMMEDIATE')
        try:
            removed, saved = 0, 0
            for doc_id, url, digest, nbytes in victims:
                if conn.execute(f'SELECT 1 FROM documents d WHERE d.id=? AND {where}',
                                (doc_id, cutoff_day)).fetchone() is None:
                    continue  # linked or refreshed meanwhile
                conn.executemany('INSERT OR REPLACE INTO document_fingerprints VALUES (?,?)',
                                 [(f, now) for f in fingerprints(url, digest)])
                conn.execute('DELETE FROM documents WHERE id=?', (doc_id,))
                if _has_table(conn, 'archived_payloads'):
                    conn.execute("DELETE FROM archived_payloads WHERE kind='document' AND record_id=?",
                                 (str(doc_id),))
                removed += 1
                saved += int(nbytes or 0)
            self._ledger(conn, 'documents_unlinked', f'{victims[0][0]}..{victims[-1][0]}',
                         bytes_=saved, detail={'documents': removed})
            conn.commit()
        except BaseException:
            conn.rollback()
            raise
        report.update(documents=removed, bytes=saved)
        return report

    def _document_body_rounds(self, conn, values):
        """Old, low-value rounds that already have a digest, lowest V first."""
        if not values:
            return []
        ranked = sorted(values.values())
        quantile = min(1.0, max(0.0, float(self.config['document_body_value_quantile'])))
        ceiling = ranked[min(len(ranked) - 1, int(quantile * (len(ranked) - 1)))]
        cutoff_day = _day(_now() - timedelta(days=float(self.config['document_body_days'])))
        return [row[0] for row in conn.execute(
            f'''SELECT v.round_id FROM round_value v JOIN research_rounds r ON r.id=v.round_id
            WHERE v.value<=? AND v.completed_day<? AND r.status IN ('completed','failed')
            AND {_digested(conn, 'v.round_id')}
            ORDER BY v.value,v.round_id''', (ceiling, cutoff_day))]

    def _document_links(self, conn, doc_id) -> set:
        links = {row[0] for row in conn.execute(
            '''SELECT r.value FROM lineage_document_id d JOIN lineage_edges e ON e.document_id=d.k
            JOIN lineage_round_id r ON r.k=e.round_id WHERE d.value=?''', (doc_id,))}
        own = conn.execute("SELECT round_id FROM documents WHERE id=? AND COALESCE(round_id,'')<>''",
                           (doc_id,)).fetchone()
        return links | ({own[0]} if own else set())

    def rule_document_bodies(self, conn, values, deadline, *, scan_complete: bool) -> Dict[str, Any]:
        """Clear bodies of linked documents; id, URL, title, hash and links stay."""
        report = {'rounds': 0, 'documents': 0, 'bytes': 0, 'protected': 0}
        if not all(_has_table(conn, t) for t in ('documents', 'research_memories', 'lineage_edges',
                                                 'lineage_round_id', 'lineage_document_id')):
            return report
        if not scan_complete:
            report['skipped'] = 'reference_scan_pending'
            return report
        accepted = self._skip_ids(conn, 'document_body')
        skip = accepted | self._skip_ids(conn, 'document_body_protected')
        eligible = self._document_body_rounds(conn, values)
        order = [r for r in eligible if r not in skip]
        report['candidates'] = len(order)
        if not order:
            return report
        if conn.in_transaction:
            conn.commit()
        version = conn.execute('PRAGMA data_version').fetchone()[0]
        references = self._referenced_documents(conn)
        if references is None:
            report['skipped'] = 'unresolved_wiki_reference'
            return report
        eligible = set(eligible)
        accepted &= eligible
        reasons: Dict[str, List[str]] = {}

        def blocked(round_id):
            if round_id not in reasons:
                reasons[round_id] = self._round_reasons(round_id)
            return reasons[round_id]

        cutoff_day = _day(_now() - timedelta(days=float(self.config['document_body_days'])))
        size = self._size
        limit = int(self.config['document_body_batch'])
        done, victims, seen = [], [], set()
        for round_id in order:
            # The first round always completes, so a small budget still progresses.
            if done and (len(done) >= int(self.config['document_body_rounds_per_step'])
                         or len(victims) >= limit or time.monotonic() >= deadline):
                break
            if blocked(round_id):
                self._ledger(conn, 'document_body_protected', round_id, round_id=round_id,
                             status='protected', detail=blocked(round_id))
                report['protected'] += 1
                if time.monotonic() >= deadline:
                    break
                continue
            accepted.add(round_id)
            for doc_id, url, nbytes in conn.execute(
                    f'''SELECT DISTINCT d.id,d.url,{size}(d.content) FROM lineage_round_id r
                    JOIN lineage_edges e ON e.round_id=r.k JOIN lineage_document_id x ON x.k=e.document_id
                    JOIN documents d ON d.id=x.value WHERE r.value=? AND {size}(d.content)>0
                    AND COALESCE(d.content_hash,'')<>'' AND substr(d.created_at,1,10)<?
                    AND substr(COALESCE(d.crawled_at,d.created_at),1,10)<?''',
                    (round_id, cutoff_day, cutoff_day)).fetchall():
                if (doc_id in seen or not _DOC_ID.fullmatch(str(doc_id)) or doc_id in references[0]
                        or (url or '') in references[1]):
                    continue
                # A shared document waits until its last linked round is accepted.
                links = self._document_links(conn, doc_id)
                if links <= accepted and not any(blocked(r) for r in links):
                    seen.add(doc_id)
                    victims.append((doc_id, url, int(nbytes), round_id, links))
            done.append(round_id)
        conn.commit()
        totals = {r: [0, 0] for r in done}
        if self.mode != 'enforce':
            for _, _, nbytes, owner, _ in victims:
                totals[owner][0] += 1
                totals[owner][1] += nbytes
        else:
            conn.execute('BEGIN IMMEDIATE')
            try:
                # Re-verify against what was committed while candidates were chosen.
                # No other writer can commit from here on.
                if conn.execute('PRAGMA data_version').fetchone()[0] != version:
                    reasons.clear()
                    if not self.scan(conn, float('inf')):
                        raise RuntimeError('reference scan did not catch up')
                    references = self._referenced_documents(conn)
                    eligible = set(self._document_body_rounds(conn, values))
                else:
                    # Wiki pages live outside the database: always re-read them.
                    wiki = self._wiki_references()
                    references = None if wiki is None else (references[0] | wiki[0], references[1] | wiki[1])
                for doc_id, url, nbytes, owner, _ in victims:
                    if (references is None or doc_id in references[0] or (url or '') in references[1]):
                        continue
                    links = self._document_links(conn, doc_id)
                    if not links or not links <= (accepted & eligible) or any(blocked(r) for r in links):
                        continue
                    if conn.execute(
                            f'''UPDATE documents SET content='' WHERE id=? AND url IS ? AND {size}(content)=?
                            AND substr(created_at,1,10)<? AND substr(COALESCE(crawled_at,created_at),1,10)<?
                            AND COALESCE(content_hash,'')<>\'\'''',
                            (doc_id, url, nbytes, cutoff_day, cutoff_day)).rowcount:
                        totals[owner][0] += 1
                        totals[owner][1] += nbytes
                report['guarded'] = len(victims) - sum(n for n, _ in totals.values())
                self._record_document_bodies(conn, totals, values)
                conn.commit()
            except BaseException:
                conn.rollback()
                raise
        if self.mode != 'enforce':
            self._record_document_bodies(conn, totals, values)
            conn.commit()
        report.update(rounds=len(done), documents=sum(n for n, _ in totals.values()),
                      bytes=sum(b for _, b in totals.values()))
        return report

    def _record_document_bodies(self, conn, totals, values):
        for round_id, (count, nbytes) in totals.items():
            self._ledger(conn, 'document_body', round_id, round_id=round_id, bytes_=nbytes,
                         value=values.get(round_id), detail={'documents': count})

    def _cite_chunk(self, conn, table, low, high) -> int:
        """Read rows (low, low+chunk] of a rowid table for document-id citations."""
        from .compressed_json import unpack_text
        top = min(high, low + max(100, int(self.config['scan_chunk_rows'])))
        for row in conn.execute(f'SELECT * FROM "{table}" WHERE rowid>? AND rowid<=?', (low, top)):
            for value in row:
                if isinstance(value, (bytes, bytearray)):
                    try:
                        value = unpack_text(value)
                    except (ValueError, zlib.error):
                        continue
                if isinstance(value, str) and 'doc_' in value:
                    self._cited.update(_DOC_ID.findall(value))
        return top

    def _text_document_refs(self, conn, deadline, *, sweep=True) -> Optional[set]:
        """Document ids cited as text outside the documents' own lineage.

        None until every inserted row has been read; rows rewritten in place are
        caught by a sweep every ``value_refresh_seconds``.
        """
        tables = []
        for (table,) in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall():
            if (table.startswith(('sqlite_', 'document_search', 'lineage_', 'metabolism_'))
                    or table in ('documents', 'forget_ledger', 'document_fingerprints', 'round_value',
                                 'archived_payloads')):
                continue
            try:
                top = conn.execute(f'SELECT COALESCE(max(rowid),0) FROM "{table}"').fetchone()[0]
            except sqlite3.OperationalError:  # WITHOUT ROWID: small bookkeeping tables
                if time.monotonic() >= deadline:
                    return None
                for row in conn.execute(f'SELECT * FROM "{table}"'):
                    for value in row:
                        if isinstance(value, str) and 'doc_' in value:
                            self._cited.update(_DOC_ID.findall(value))
                continue
            tables.append((table, top))
        for table, top in tables:
            while self._cite_tail.get(table, 0) < top:
                if time.monotonic() >= deadline:
                    return None
                self._cite_tail[table] = self._cite_chunk(conn, table, self._cite_tail.get(table, 0), top)
        if not sweep:
            return self._cited
        if self._cite_sweep is None and (
                time.monotonic() - self._cite_swept_at >= float(self.config['value_refresh_seconds'])):
            self._cite_sweep = {}
        if self._cite_sweep is not None:
            for table, _ in tables:
                while self._cite_sweep.get(table, 0) < self._cite_tail.get(table, 0):
                    if time.monotonic() >= deadline:
                        return self._cited
                    self._cite_sweep[table] = self._cite_chunk(
                        conn, table, self._cite_sweep.get(table, 0), self._cite_tail.get(table, 0))
            self._cite_sweep, self._cite_swept_at = None, time.monotonic()
        return self._cited

    def rule_document_forget(self, conn, values, deadline, *, scan_complete: bool) -> Dict[str, Any]:
        """Delete documents whose every linked round is low-value, digested and body-cleared.

        Lowest V first and only under database pressure. Rows, dimension keys and
        lineage edges go; fingerprints and the forgotten ids stay in the ledger.
        """
        report = {'rounds': 0, 'documents': 0, 'bytes': 0, 'protected': 0}
        if not all(_has_table(conn, t) for t in ('documents', 'lineage_edges', 'lineage_round_id',
                                                 'lineage_document_id')):
            return report
        if not scan_complete:
            report['skipped'] = 'reference_scan_pending'
            return report
        bodies = self._skip_ids(conn, 'document_body')
        accepted = self._skip_ids(conn, 'document_forget')
        skip = accepted | self._skip_ids(conn, 'document_forget_protected')
        eligible_order = [r for r in self._document_body_rounds(conn, values) if r in bodies]
        order = [r for r in eligible_order if r not in skip]
        report['candidates'] = len(order)
        if not order:
            return report
        cited = self._text_document_refs(conn, deadline)
        if cited is None:
            report['skipped'] = 'citation_scan_pending'
            return report
        if conn.in_transaction:
            conn.commit()
        version = conn.execute('PRAGMA data_version').fetchone()[0]
        references = self._referenced_documents(conn)
        if references is None:
            report['skipped'] = 'unresolved_wiki_reference'
            return report
        eligible = set(eligible_order)
        accepted &= eligible
        reasons: Dict[str, List[str]] = {}

        def blocked(round_id):
            if round_id not in reasons:
                reasons[round_id] = self._round_reasons(round_id)
            return reasons[round_id]

        cutoff_day = _day(_now() - timedelta(days=float(self.config['document_body_days'])))
        size = self._size
        doc_columns = _columns(conn, 'documents')
        cost = '+'.join(f'COALESCE({size}(d."{c}"),0)' for c in
                        ('id', 'title', 'url', 'keywords', 'content_hash', 'embedding') if c in doc_columns)
        # Observe plans ahead of body clearing: count bodies that rule would clear.
        emptied = f'COALESCE({size}(d.content),0)=0'
        if self.mode != 'enforce':
            emptied = (f"({emptied} OR (COALESCE(d.content_hash,'')<>'' AND "
                       f"substr(COALESCE(d.crawled_at,d.created_at),1,10)<'{cutoff_day}'))")
        limit = int(self.config['document_forget_batch'])
        done, victims, seen = [], [], set()
        for round_id in order:
            if done and (len(done) >= int(self.config['document_forget_rounds_per_step'])
                         or len(victims) >= limit or time.monotonic() >= deadline):
                break
            if blocked(round_id):
                self._ledger(conn, 'document_forget_protected', round_id, round_id=round_id,
                             status='protected', detail=blocked(round_id))
                report['protected'] += 1
                continue
            accepted.add(round_id)
            for doc_id, url, digest, nbytes in conn.execute(
                    f'''SELECT DISTINCT d.id,d.url,d.content_hash,{cost} FROM lineage_round_id r
                    JOIN lineage_edges e ON e.round_id=r.k JOIN lineage_document_id x ON x.k=e.document_id
                    JOIN documents d ON d.id=x.value WHERE r.value=? AND {emptied}
                    AND substr(d.created_at,1,10)<?''', (round_id, cutoff_day)).fetchall():
                if (doc_id in seen or not _DOC_ID.fullmatch(str(doc_id)) or doc_id in references[0]
                        or doc_id in cited or (url or '') in references[1]):
                    continue
                links = self._document_links(conn, doc_id)
                if links <= accepted and not any(blocked(r) for r in links):
                    seen.add(doc_id)
                    victims.append((doc_id, url, digest, int(nbytes or 0), round_id))
            done.append(round_id)
        conn.commit()
        totals = {r: [[], 0] for r in done}
        if self.mode != 'enforce':
            for doc_id, _, _, nbytes, owner in victims:
                totals[owner][0].append(doc_id)
                totals[owner][1] += nbytes
        elif victims:
            cold = {}
            if _has_table(conn, 'archived_payloads'):
                for doc_id, *_ in victims:
                    found = conn.execute("SELECT locator_json FROM archived_payloads WHERE kind='document' "
                                         "AND record_id=?", (str(doc_id),)).fetchone()
                    if found:
                        locator = json.loads(found[0])
                        cold[doc_id] = ('document', locator['key'], locator['revision'])
            conn.execute('BEGIN IMMEDIATE')
            try:
                if conn.execute('PRAGMA data_version').fetchone()[0] != version:
                    reasons.clear()
                    if not self.scan(conn, float('inf')):
                        raise RuntimeError('reference scan did not catch up')
                    references = self._referenced_documents(conn)
                    cited = self._text_document_refs(conn, float('inf'), sweep=False)
                    eligible = set(self._document_body_rounds(conn, values))
                else:
                    wiki = self._wiki_references()
                    references = None if wiki is None else (references[0] | wiki[0], references[1] | wiki[1])
                if references is None:
                    conn.rollback()
                    report['skipped'] = 'unresolved_wiki_reference'
                    return report
                now = _iso(_now())
                for doc_id, url, digest, nbytes, owner in victims:
                    if doc_id in references[0] or doc_id in cited or (url or '') in references[1]:
                        continue
                    links = self._document_links(conn, doc_id)
                    if not links or not links <= (accepted & eligible) or any(blocked(r) for r in links):
                        continue
                    key = conn.execute(f'''SELECT x.k FROM documents d JOIN lineage_document_id x ON x.value=d.id
                        WHERE d.id=? AND d.url IS ? AND COALESCE({size}(d.content),0)=0''',
                                       (doc_id, url)).fetchone()
                    if key is None:
                        continue
                    conn.executemany('INSERT OR REPLACE INTO document_fingerprints VALUES (?,?)',
                                     [(f, now) for f in fingerprints(url, digest)])
                    conn.execute('DELETE FROM lineage_edges WHERE document_id=?', (key[0],))
                    conn.execute('DELETE FROM lineage_document_id WHERE k=?', (key[0],))
                    conn.execute('DELETE FROM documents WHERE id=?', (doc_id,))
                    if _has_table(conn, 'archived_payloads'):
                        conn.execute("DELETE FROM archived_payloads WHERE kind='document' AND record_id=?",
                                     (str(doc_id),))
                    totals[owner][0].append(doc_id)
                    totals[owner][1] += nbytes
                report['guarded'] = len(victims) - sum(len(v[0]) for v in totals.values())
                self._record_document_forget(conn, totals, values)
                conn.commit()
            except BaseException:
                conn.rollback()
                raise
            deleted = [cold[d] for ids, _ in totals.values() for d in ids if d in cold]
            if deleted:
                # After the hot commit: a crash leaves at worst an orphaned cold copy.
                self.archive.forget(deleted, reason='document_forget')
        if self.mode != 'enforce' or not victims:
            self._record_document_forget(conn, totals, values)
            conn.commit()
        report.update(rounds=len(done), documents=sum(len(v[0]) for v in totals.values()),
                      bytes=sum(v[1] for v in totals.values()))
        return report

    def _record_document_forget(self, conn, totals, values):
        for round_id, (ids, nbytes) in totals.items():
            self._ledger(conn, 'document_forget', round_id, round_id=round_id, bytes_=nbytes,
                         value=values.get(round_id), detail={'documents': len(ids), 'ids': sorted(ids)})

    def rule_pack_turns(self, conn, deadline) -> Dict[str, Any]:
        """Losslessly pack large parsed committee outputs of old, closed rounds.

        Only turns whose raw output already left the hot table are packed, so
        cold-payload packing never sees a packed row. Readers unpack via
        ``compressed_json.unpack_text``.
        """
        from .compressed_json import pack_text, unpack_text
        report = {'turns': 0, 'bytes': 0}
        if not all(_has_table(conn, t) for t in ('committee_turns', 'committee_meetings', 'research_rounds')) \
                or not {'parsed_output_json', 'raw_output'} <= set(_columns(conn, 'committee_turns')):
            return report
        cutoff = _day(_now() - timedelta(days=float(self.config['hot_compact_days'])))
        minimum = int(self.config['text_min_bytes'])
        cursor = int(self._state(conn, 'pack_turns_cursor', 0) or 0)
        top = conn.execute('SELECT COALESCE(max(id),0) FROM committee_turns').fetchone()[0]
        chunk = int(self.config['pack_turns_batch'])
        updates, last = [], cursor
        while last < top and len(updates) < chunk and time.monotonic() < deadline:
            rows = conn.execute(
                f'''SELECT t.id,t.parsed_output_json,r.status,r.completed_at,
                COALESCE(r.updated_at,r.started_at) FROM committee_turns t
                LEFT JOIN committee_meetings m ON m.id=t.meeting_id LEFT JOIN research_rounds r ON r.id=m.round_id
                WHERE t.id>? AND t.id<=? AND typeof(t.parsed_output_json)='text'
                AND {self._size}(t.parsed_output_json)>=? AND length(t.raw_output)=0''',
                (last, last + chunk, minimum)).fetchall()
            for turn_id, text, status, completed, touched in rows:
                closed = status in ('completed', 'failed') and completed
                if not closed and (status is None or str(touched or '')[:10] < cutoff):
                    continue  # orphaned or abandoned round: never eligible, never blocking
                if not closed or str(completed)[:10] >= cutoff:
                    # Still live or too recent: the cursor must not pass it.
                    top = min(top, turn_id - 1)
                    continue
                packed = pack_text(text)
                if packed is not None and unpack_text(packed) == text:
                    updates.append((turn_id, text, packed))
            last = min(last + chunk, top)
        if not updates and last == cursor:
            return report
        saved = sum(_utf8(text) - len(packed) for _, text, packed in updates)
        if self.mode == 'enforce':
            conn.execute('BEGIN IMMEDIATE')
            try:
                saved = 0
                for turn_id, text, packed in updates:
                    if conn.execute('UPDATE committee_turns SET parsed_output_json=? WHERE id=? '
                                    'AND parsed_output_json=?', (packed, turn_id, text)).rowcount:
                        saved += _utf8(text) - len(packed)
                self._set_state(conn, 'pack_turns_cursor', last)
                if updates:
                    self._ledger(conn, 'pack_turns', f'{updates[0][0]}..{updates[-1][0]}', bytes_=saved,
                                 detail={'turns': len(updates), 'lossless': True})
                conn.commit()
            except BaseException:
                conn.rollback()
                raise
        elif updates:
            # Observe: plan once per range; the cursor stays so enforce redoes it.
            self._ledger(conn, 'pack_turns', f'{updates[0][0]}..{updates[-1][0]}', bytes_=saved,
                         detail={'turns': len(updates), 'lossless': True})
            conn.commit()
        report.update(turns=len(updates), bytes=saved, cursor=last)
        return report

    # ------------------------------------------------------------ cold rules
    def _hot_revisions(self, conn) -> set:
        found = set()
        sources = (('archived_payloads', 'locator_json'), ('storage_jobs', 'locator_json'),
                   ('storage_jobs', 'manifest_hash'), ('memory_units', 'locator_json'),
                   ('research_memories', 'memory_json'))
        for table, column in sources:
            if _has_table(conn, table) and column in _columns(conn, table):
                for (text,) in conn.execute(f'SELECT "{column}" FROM "{table}" WHERE "{column}" IS NOT NULL'):
                    found.update(_REVISION.findall(str(text)))
        return found

    def rule_superseded(self, conn) -> Dict[str, Any]:
        report = {'revisions': 0, 'raw_bytes': 0}
        if not self.archive.refs_complete():
            report['skipped'] = 'refcounts_pending'
            return report
        today = 'observe:' + _day(_now())
        if self.mode == 'observe' and today in self._skip_ids(conn, 'archive_superseded'):
            return report
        if self.mode == 'enforce' and time.monotonic() < self._superseded_due:
            report['deferred'] = self._superseded_pending
            return report
        if conn.in_transaction:
            conn.commit()  # an open snapshot would hide newly published references

        def live_revisions(archive_conn=None):
            return self._hot_revisions(conn) | self.archive.referenced_revisions(
                cache=self._ref_cache, conn=archive_conn)

        limit = int(self.config['superseded_batch']) if self.mode == 'enforce' else 1000000
        candidates = self.archive.superseded_candidates(
            live_revisions(), keep_per_day=int(self.config['revision_keep_per_day']), limit=limit)
        if self.mode == 'observe':
            self._ledger(conn, 'archive_superseded', today, detail={'revisions': len(candidates)})
            conn.commit()
            report['revisions'] = len(candidates)
            return report

        def guard(archive_conn, items):
            # Re-verify under the archive write lock, against live references.
            live = live_revisions(archive_conn)
            return [item for item in items if item[2] not in live
                    and self.archive.has_newer_revision(archive_conn, *item)]

        if candidates:
            # Not gated on the step deadline: computing protection alone costs
            # seconds on a real store, so gating meant no progress ever. The
            # interval below bounds how often a step may overrun instead.
            result = self.archive.forget(candidates, reason='superseded', guard=guard)
            report.update(revisions=result['forgotten'], raw_bytes=result['raw_bytes'],
                          guarded=result['guarded'])
            self._ledger(conn, 'archive_superseded', _iso(_now()), bytes_=result['raw_bytes'],
                         detail={'revisions': result['forgotten'], 'guarded': result['guarded']})
            conn.commit()
        self._superseded_pending = bool(report['revisions']) and len(candidates) >= limit
        self._superseded_due = time.monotonic() + float(self.config[
            'superseded_interval_seconds' if self._superseded_pending else 'value_refresh_seconds'])
        return report

    def _round_cold_items(self, conn, round_id):
        items, batches, hot_turns, hot_diagnostics = [], set(), [], []
        items.extend(('round', round_id, revision) for revision in self.archive.revisions('round', round_id))
        payload_sources = []
        if _has_table(conn, 'committee_turns'):
            payload_sources.append(('committee_turn', '''SELECT CAST(t.id AS TEXT),length(t.raw_output)>0
                FROM committee_turns t JOIN committee_meetings m ON m.id=t.meeting_id WHERE m.round_id=?'''))
        if _has_table(conn, 'research_stage_diagnostics') and 'round_id' in _columns(conn, 'research_stage_diagnostics'):
            payload_sources.append(('research_diagnostic', '''SELECT CAST(id AS TEXT),length(raw_excerpt)>0
                FROM research_stage_diagnostics WHERE round_id=?'''))
        has_archived = _has_table(conn, 'archived_payloads')
        for kind, sql in payload_sources:
            for record_id, hot in conn.execute(sql, (round_id,)).fetchall():
                if hot:
                    (hot_turns if kind == 'committee_turn' else hot_diagnostics).append(record_id)
                found = conn.execute('SELECT locator_json FROM archived_payloads WHERE kind=? AND record_id=?',
                                     (kind, record_id)).fetchone() if has_archived else None
                if not found:
                    continue
                locator = json.loads(found[0])
                if locator.get('member'):
                    items.append(('payload_member', locator['member'], locator['member_hash']))
                    batches.add((locator['key'], locator['revision']))
                else:
                    items.append((locator['kind'], locator['key'], locator['revision']))
        return items, batches, hot_turns, hot_diagnostics

    def rule_cold_rounds(self, conn, deadline) -> Dict[str, Any]:
        """Forget raw text of the lowest-value rounds that already have a digest."""
        report = {'rounds': 0, 'raw_bytes': 0, 'protected': 0}
        if _digested(conn, 'v.round_id') == '0':
            return report
        cutoff_day = _day(_now() - timedelta(days=float(self.config['cold_forget_min_age_days'])))
        skip = self._skip_ids(conn, 'cold_round', 'cold_round_protected')
        rows = conn.execute(
            f'''SELECT v.round_id,v.value FROM round_value v WHERE v.completed_day<?
            AND {_digested(conn, 'v.round_id')}
            ORDER BY v.value,v.round_id''', (cutoff_day,)).fetchall()
        level = float(self._state(conn, 'inflation_l', 0) or 0)
        quota = int(self.config['cold_rounds_per_step'])
        heavy = 0
        for round_id, value in rows:
            # The quota bounds archive rewrites; rounds holding only small payloads
            # must not starve the bulky ones behind them in value order.
            if heavy >= quota or report['rounds'] >= quota * 20 or time.monotonic() >= deadline:
                break
            if round_id in skip:
                continue
            reasons = self._round_reasons(round_id)
            if reasons:
                self._ledger(conn, 'cold_round_protected', round_id, round_id=round_id,
                             status='protected', detail=reasons)
                conn.commit()
                report['protected'] += 1
                continue
            items, batches, hot_turns, hot_diagnostics = self._round_cold_items(conn, round_id)
            raw_bytes = 0
            detail = {'archive_items': len(items), 'hot_turns': len(hot_turns),
                      'hot_diagnostics': len(hot_diagnostics), 'batches': len(batches)}
            if not (items or batches or hot_turns or hot_diagnostics):
                # Nothing left to forget: record it so it is never rescanned, without
                # spending the per-step quota or raising the eviction level.
                self._ledger(conn, 'cold_round', round_id, round_id=round_id, value=value,
                             detail={**detail, 'empty': True})
                conn.commit()
                report['empty'] = report.get('empty', 0) + 1
                continue
            if self.mode == 'enforce':
                if items:
                    raw_bytes = self.archive.forget(items, reason='low_value')['raw_bytes']
                conn.execute('BEGIN IMMEDIATE')
                try:
                    # Low-value raw text never needs to enter the archive.
                    if hot_turns:
                        conn.executemany("UPDATE committee_turns SET raw_output='' WHERE id=?",
                                         [(t,) for t in hot_turns])
                    if hot_diagnostics:
                        conn.executemany("UPDATE research_stage_diagnostics SET raw_excerpt='' WHERE id=?",
                                         [(d,) for d in hot_diagnostics])
                    conn.executemany('INSERT OR IGNORE INTO metabolism_dirty_batches VALUES (?,?)',
                                     sorted(batches))
                    level = max(level, float(value))
                    self._set_state(conn, 'inflation_l', level)
                    self._ledger(conn, 'cold_round', round_id, round_id=round_id, bytes_=raw_bytes,
                                 value=value, detail=detail)
                    conn.commit()
                except BaseException:
                    conn.rollback()
                    raise
            else:
                self._ledger(conn, 'cold_round', round_id, round_id=round_id, value=value, detail=detail)
                conn.commit()
            report['rounds'] += 1
            report['raw_bytes'] += raw_bytes
            heavy += any(kind == 'round' for kind, _, _ in items)
        return report

    def rule_compact_batches(self, conn, deadline, limit=4) -> Dict[str, Any]:
        """LSM compaction: rewrite batches whose members are mostly dead."""
        report = {'batches': 0, 'members_kept': 0, 'members_dropped': 0}
        if self.mode != 'enforce':
            return report
        dirty = conn.execute('SELECT batch_key,revision FROM metabolism_dirty_batches LIMIT ?', (limit,)).fetchall()
        threshold = float(self.config['batch_compact_dead_ratio'])
        for key, revision in dirty:
            if time.monotonic() >= deadline:
                break
            old = {'archive_path': str(self.archive.path), 'kind': 'payload_batch', 'key': key, 'revision': revision}
            try:
                members = ArchiveStore.read(old)['members']
            except ArchiveForgotten:
                members = None
            if members:
                pointers = {}
                for name in members:
                    kind, _, record_id = name.partition(':')
                    found = conn.execute('SELECT locator_json FROM archived_payloads WHERE kind=? AND record_id=?',
                                         (kind, record_id)).fetchone()
                    if found:
                        locator = json.loads(found[0])
                        if locator.get('revision') == revision and locator.get('member') == name:
                            pointers[name] = (found[0], locator)
                tombs = self.archive.tombstoned(('payload_member', name, content_hash(row))
                                                for name, row in members.items())
                live = {name: row for name, row in members.items() if name in pointers
                        and ('payload_member', name, content_hash(row)) not in tombs}
                if len(members) - len(live) < threshold * len(members):
                    conn.execute('DELETE FROM metabolism_dirty_batches WHERE batch_key=? AND revision=?',
                                 (key, revision))
                    conn.commit()
                    continue
                new = None
                if live:
                    new = self.archive.put('payload_batch', content_hash(live), {'members': live})
                    conn.execute('BEGIN IMMEDIATE')
                    try:
                        for name, row in live.items():
                            kind, _, record_id = name.partition(':')
                            pointer = {**pointers[name][1], **new, 'member': name,
                                       'member_hash': content_hash(row)}
                            conn.execute('UPDATE archived_payloads SET locator_json=? WHERE kind=? AND record_id=? '
                                         'AND locator_json=?',
                                         (json.dumps(pointer), kind, record_id, pointers[name][0]))
                        conn.commit()
                    except BaseException:
                        conn.rollback()
                        raise
                self.archive.forget([('payload_batch', key, revision)], reason='compacted', replaced_by=new and {
                    'kind': new['kind'], 'key': new['key'], 'revision': new['revision']})
                report['batches'] += 1
                report['members_kept'] += len(live)
                report['members_dropped'] += len(members) - len(live)
            conn.execute('DELETE FROM metabolism_dirty_batches WHERE batch_key=? AND revision=?', (key, revision))
            conn.commit()
        return report

    # ------------------------------------------------------------------ step
    def step(self, *, db_ratio: float, db_target: float = .60, budget_seconds: float = 4.0) -> Dict[str, Any]:
        deadline = time.monotonic() + max(.5, float(budget_seconds))
        report: Dict[str, Any] = {'mode': self.mode, 'progressed': False, 'rules': {}}
        rules = report['rules']
        conn = sqlite3.connect(self.db_path, timeout=.5)
        try:
            ensure_schema(conn)
            scan_complete = self.scan(conn, deadline)
            report['scan_complete'] = scan_complete
            values = self._values(conn)
            # Additive, so it runs in observe mode too: a digest is what makes
            # a closed round eligible for every raw-text rule below.
            from .distiller import digest_backlog
            rules['digests'] = digest_backlog(conn, values, time.monotonic() + max(
                .2, (deadline - time.monotonic()) * .2), self.config)
            rules['refs'] = self.archive.backfill_refs(
                budget_seconds=max(.2, min(1.0, deadline - time.monotonic())))
            usage = self.archive.usage()
            report.update(db_ratio=round(db_ratio, 4), archive_ratio=round(usage['ratio'], 4))
            def share(fraction):
                # A slow rule must not starve the others within one step.
                now = time.monotonic()
                return now + max(0.0, deadline - now) * fraction

            if db_ratio > db_target and time.monotonic() < deadline:
                rules['hot_rounds'] = self.rule_hot_rounds(conn, values, share(.4))
                rules['documents'] = self.rule_documents(conn, share(.5), scan_complete=scan_complete)
                rules['document_bodies'] = self.rule_document_bodies(
                    conn, values, share(.5), scan_complete=scan_complete)
                rules['pack_turns'] = self.rule_pack_turns(conn, share(.5))
                rules['document_forget'] = self.rule_document_forget(
                    conn, values, share(.5), scan_complete=scan_complete)
            if usage['ratio'] > float(self.config['archive_target_ratio']) and time.monotonic() < deadline:
                pending = conn.execute('SELECT count(*) FROM metabolism_dirty_batches').fetchone()[0]
                if pending < 50:
                    rules['cold_rounds'] = self.rule_cold_rounds(conn, share(.5))
            rules['batches'] = self.rule_compact_batches(conn, share(.6))
            if usage['ratio'] > float(self.config['archive_target_ratio']):
                # Last: it may overrun, and must not starve the rules that free most space.
                rules['superseded'] = self.rule_superseded(conn)
            if self.mode == 'enforce':
                rules['sweep'] = self.archive.sweep(budget_seconds=max(.2, deadline - time.monotonic()))
            if self.mode == 'enforce':
                report['progressed'] = bool(
                    rules.get('hot_rounds', {}).get('bytes') or rules.get('documents', {}).get('documents')
                    or rules.get('document_bodies', {}).get('documents') or rules.get('pack_turns', {}).get('turns')
                    or rules.get('document_forget', {}).get('documents')
                    or rules.get('superseded', {}).get('revisions') or rules.get('cold_rounds', {}).get('rounds')
                    or rules.get('batches', {}).get('batches') or rules.get('sweep', {}).get('blobs_deleted')
                    or rules.get('sweep', {}).get('pages_vacuumed'))
            report['can_continue'] = bool(
                not scan_complete or not rules['refs'].get('complete')
                or rules.get('hot_rounds', {}).get('rounds') or rules.get('documents', {}).get('documents')
                or rules.get('document_bodies', {}).get('rounds') or rules.get('document_bodies', {}).get('protected')
                or (self.mode == 'enforce' and rules.get('pack_turns', {}).get('turns'))
                or rules.get('document_forget', {}).get('rounds') or rules.get('document_forget', {}).get('protected')
                or rules.get('cold_rounds', {}).get('rounds') or rules.get('superseded', {}).get('revisions')
                or rules.get('superseded', {}).get('deferred') or rules['digests'].get('digested'))
        except (sqlite3.OperationalError, BlockingIOError) as exc:
            if conn.in_transaction:
                conn.rollback()
            if isinstance(exc, sqlite3.OperationalError) and 'locked' not in str(exc) and 'busy' not in str(exc):
                raise
            report.update(status='writer_busy', can_continue=True)
        finally:
            conn.close()
        return report
