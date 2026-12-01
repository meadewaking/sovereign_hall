"""Lossless hot storage for verbose research audit events."""
from __future__ import annotations

from contextlib import closing
from pathlib import Path
import sqlite3

from .compressed_json import pack_text

# Identity proofs, search receipts, execution and prediction settlement keep
# their existing SQLite JSON interface for direct audit consumers.
PACKABLE_RESEARCH_EVENTS = (
    'EvidenceTimeContextPrepared',
    'ResearchFulltextAcquired',
    'ResearchInputFrozen',
)
MIN_PAYLOAD_BYTES = 1024
_CURSOR = 'lossless_research_events_cursor_v1'


def encode_research_event(event_type: str, payload: str) -> str | bytes:
    if event_type in PACKABLE_RESEARCH_EVENTS and len(payload.encode('utf-8')) >= MIN_PAYLOAD_BYTES:
        return pack_text(payload) or payload
    return payload


def pack_research_event_history(db_path: Path) -> dict:
    """Scan a bounded ID range and commit packed values with the resume cursor."""
    result = {'events_packed': 0, 'bytes_saved': 0, 'can_continue': False}
    uri = Path(db_path).resolve().as_uri() + '?mode=rw'
    with closing(sqlite3.connect(uri, uri=True, timeout=.1)) as conn:
        tables = {row[0] for row in conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name IN ('round_events','metabolism_state')"
        )}
        if len(tables) != 2:
            return result
        previous = conn.execute('SELECT value FROM metabolism_state WHERE key=?', (_CURSOR,)).fetchone()
        start = int(previous[0]) if previous else 0
        last_id = conn.execute('SELECT coalesce(max(id),0) FROM round_events').fetchone()[0]
        if last_id <= start:
            return result
        end = min(start + 8192, last_id)
        batch_size = 256
        marks = ','.join('?' for _ in PACKABLE_RESEARCH_EVENTS)
        candidates = conn.execute(f'''SELECT id,event_type,payload_json FROM round_events
            WHERE id>? AND id<=? AND event_type IN ({marks}) AND typeof(payload_json)='text'
              AND length(CAST(payload_json AS BLOB))>=?
            ORDER BY id LIMIT ?''', (start, end, *PACKABLE_RESEARCH_EVENTS, MIN_PAYLOAD_BYTES, batch_size + 1)).fetchall()
        if len(candidates) > batch_size:
            candidates = candidates[:batch_size]
            end = candidates[-1][0]
        updates = []
        for event_id, event_type, payload in candidates:
            packed = encode_research_event(event_type, payload)
            if isinstance(packed, bytes):
                updates.append((packed, event_id, payload))

        try:
            with conn:
                conn.execute('BEGIN IMMEDIATE')
                current = conn.execute('SELECT value FROM metabolism_state WHERE key=?', (_CURSOR,)).fetchone()
                if current != previous:
                    return {**result, 'can_continue': True}
                for packed, event_id, payload in updates:
                    updated = conn.execute('UPDATE round_events SET payload_json=? WHERE id=? AND payload_json=?',
                                           (packed, event_id, payload))
                    if updated.rowcount:
                        result['events_packed'] += 1
                        result['bytes_saved'] += len(payload.encode('utf-8')) - len(packed)
                conn.execute('INSERT OR REPLACE INTO metabolism_state VALUES (?,?)', (_CURSOR, str(end)))
        except sqlite3.OperationalError as exc:
            if getattr(exc, 'sqlite_errorcode', 0) & 0xff in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
                return {'events_packed': 0, 'bytes_saved': 0, 'can_continue': True, 'status': 'writer_busy'}
            raise
    return {**result, 'can_continue': end < last_id}
