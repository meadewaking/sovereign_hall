"""Bounded, lossless recompression of independent research CAS blobs under pressure."""
from __future__ import annotations

from contextlib import closing
import hashlib
import sqlite3
import time
import zlib

from .storage_archive import _has_table, archive_write_lock

# Not a legal zlib header. A single immutable dictionary belongs to this file.
PREFIX = b'SHD1'
_CURSOR = 'dictionary_blob_cursor_v1'
_MAX_RAW = 2 * 1024**2


def _dictionary(conn):
    row = conn.execute('SELECT payload,sha256 FROM archive_dictionary WHERE id=1').fetchone()
    if not row or not 0 < len(row[0]) <= 32768 or hashlib.sha256(row[0]).hexdigest() != row[1]:
        raise RuntimeError('Missing or corrupt archive dictionary; restore refused')
    return row[0]


def decode(payload, size, dictionary):
    if not 0 < size <= _MAX_RAW:
        raise RuntimeError('Invalid dictionary member size')
    reader = zlib.decompressobj(zdict=dictionary)
    raw = reader.decompress(payload[len(PREFIX):], size + 1)
    if len(raw) != size or not reader.eof or reader.unused_data:
        raise RuntimeError('Archive dictionary member size mismatch')
    return raw


def _initialize(conn, last):
    if _has_table(conn, 'archive_dictionary'):
        return _dictionary(conn)
    # Deterministic rowid strata, independent of topic, status and returns.
    # This is an encoding parameter, never an additional research input.
    stride = max(1, last // 64)
    pieces = []
    from .archive_frames import PREFIX as FRAME_PREFIX
    for start in range(1, last + 1, stride):
        row = conn.execute('''SELECT payload FROM archive_blobs WHERE rowid>=? AND raw_bytes BETWEEN 512 AND 65536
            AND rowid<? AND substr(payload,1,4)<>? ORDER BY rowid LIMIT 1''', (start, start+stride, FRAME_PREFIX)).fetchone()
        if row:
            pieces.append(zlib.decompress(row[0])[-512:])
    sample = b''.join(pieces)[-32768:]
    if not sample:
        return None
    conn.execute('''CREATE TABLE archive_dictionary(id INTEGER PRIMARY KEY CHECK(id=1),
        payload BLOB NOT NULL, sha256 TEXT NOT NULL)''')
    conn.execute('INSERT INTO archive_dictionary VALUES(1,?,?)', (sample, hashlib.sha256(sample).hexdigest()))
    return sample


def _rewrite(conn, start, dictionary):
    from .archive_frames import PREFIX as FRAME_PREFIX
    # Fetch only bounded blobs. The cursor can also pass oversized originals.
    keys = conn.execute('SELECT rowid FROM archive_blobs WHERE rowid>? ORDER BY rowid LIMIT 128', (start,)).fetchall()
    if not keys:
        return None
    end = keys[-1][0]
    changed = {}
    saved = 0
    for rowid, digest, payload, size in conn.execute('''SELECT rowid,digest,payload,raw_bytes FROM archive_blobs
            WHERE rowid>? AND rowid<=? AND raw_bytes BETWEEN 1 AND ? AND length(payload)>=96''', (start, end, _MAX_RAW)):
        if payload.startswith((PREFIX, FRAME_PREFIX)):
            continue
        raw = zlib.decompress(payload)
        if len(raw) != size or hashlib.sha256(raw).hexdigest() != digest:
            raise RuntimeError('Source blob checksum mismatch; original retained')
        compressor = zlib.compressobj(6, zdict=dictionary)
        packed = PREFIX + compressor.compress(raw) + compressor.flush()
        if len(packed) + 24 >= len(payload):
            continue
        conn.execute('UPDATE archive_blobs SET payload=? WHERE rowid=?', (packed, rowid))
        changed[rowid] = digest
        saved += len(payload)-len(packed)
    for rowid, digest in changed.items():
        stored, size = conn.execute('SELECT payload,raw_bytes FROM archive_blobs WHERE rowid=?',(rowid,)).fetchone()
        if not stored.startswith(PREFIX) or hashlib.sha256(decode(stored, size, dictionary)).hexdigest() != digest:
            raise RuntimeError('Archive readback failed; original retained')
    conn.execute('INSERT OR REPLACE INTO archive_meta VALUES(?,?)', (_CURSOR, str(end)))
    return end, len(keys), len(changed), saved


def recompress_archive(store, *, budget_seconds=2.0, max_batches=96):
    report = {'scanned': 0, 'converted': 0, 'bytes_saved': 0, 'can_continue': False}
    if not store.path.is_file():
        return report
    deadline = time.monotonic()+budget_seconds
    try:
        with archive_write_lock(store.path), closing(store._connect_rw()) as conn:
            if not _has_table(conn, 'archive_meta') or not _has_table(conn, 'archive_blobs'):
                return report
            page_size = conn.execute('PRAGMA page_size').fetchone()[0]
            conn.execute(f'PRAGMA max_page_count={max(1, store.max_bytes // page_size)}').fetchall()
            last = conn.execute('SELECT coalesce(max(rowid),0) FROM archive_blobs').fetchone()[0]
            cursor = conn.execute('SELECT value FROM archive_meta WHERE key=?', (_CURSOR,)).fetchone()
            start = int(cursor[0]) if cursor else 0
            if last <= start:
                return report
            with conn:
                conn.execute('BEGIN IMMEDIATE')
                dictionary = _initialize(conn, last)
            if dictionary is None:
                return report
            for _ in range(max_batches):
                with conn:
                    conn.execute('BEGIN IMMEDIATE')
                    step = _rewrite(conn, start, dictionary)
                if step is None:
                    break
                start, scanned, converted, saved = step
                report['scanned'] += scanned
                report['converted'] += converted
                report['bytes_saved'] += saved
                if start >= last or time.monotonic() >= deadline:
                    break
            report['can_continue'] = start < last
    except BlockingIOError:
        report.update(status='writer_busy', can_continue=True)
    except sqlite3.OperationalError as exc:
        code = getattr(exc, 'sqlite_errorcode', 0) & 0xff
        if code not in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED, sqlite3.SQLITE_FULL):
            raise
        report.update(status='capacity' if code == sqlite3.SQLITE_FULL else 'writer_busy',
                      can_continue=code != sqlite3.SQLITE_FULL)
    return report
