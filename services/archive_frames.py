"""Pack neighboring CAS values together without changing their keys or record graphs."""
from __future__ import annotations

from contextlib import closing
import hashlib
import lzma
import sqlite3
import time

from .storage_archive import _has_table, _load_blob, archive_write_lock


PREFIX = b'SHF1'
_CURSOR = 'framed_blob_cursor_v1'
_MAX_FRAME = 512 * 1024
_MAX_MEMBER = 64 * 1024
_MAX_ROWS = 128


def read_member(conn, pointer, size, cache):
    frame_id, offset = map(int, pointer[len(PREFIX):].split(b':'))
    if frame_id <= 0 or offset < 0 or not 0 < size <= _MAX_MEMBER:
        raise RuntimeError('Invalid archive frame member')
    cached = cache.get('frame')
    if cached is None or cached[0] != frame_id:
        row = conn.execute('SELECT payload,raw_bytes,sha256 FROM archive_frames WHERE id=?', (frame_id,)).fetchone()
        if row is None or not 0 < row[1] <= _MAX_FRAME:
            raise RuntimeError('Missing or invalid archive frame')
        decoder = lzma.LZMADecompressor(format=lzma.FORMAT_XZ, memlimit=32*1024**2)
        raw = decoder.decompress(row[0], max_length=row[1]+1)
        if len(raw) != row[1] or not decoder.eof or decoder.unused_data or hashlib.sha256(raw).digest() != row[2]:
            raise RuntimeError('Archive frame checksum mismatch')
        cached = cache['frame'] = (frame_id, raw)
    member = cached[1][offset:offset+size]
    if len(member) != size:
        raise RuntimeError('Invalid archive frame range')
    # The caller also checks this slice against the original CAS digest.
    return member


def _ensure_schema(conn):
    conn.execute('''CREATE TABLE IF NOT EXISTS archive_frames(
        id INTEGER PRIMARY KEY, payload BLOB NOT NULL, raw_bytes INTEGER NOT NULL,
        sha256 BLOB NOT NULL, members INTEGER NOT NULL CHECK(members>=0))''')
    # A frame belongs to live blob rows, not to whichever record initiated the
    # conversion. Sweeping one obsolete digest must keep its neighbors readable.
    conn.execute('''CREATE TRIGGER IF NOT EXISTS archive_frame_member_deleted
        AFTER DELETE ON archive_blobs WHEN substr(OLD.payload,1,4)=x'53484631'
        BEGIN
          UPDATE archive_frames SET members=members-1 WHERE id=CAST(substr(OLD.payload,5) AS INTEGER);
          DELETE FROM archive_frames WHERE id=CAST(substr(OLD.payload,5) AS INTEGER) AND members=0;
        END''')


def _occupied_pages(conn):
    return conn.execute('PRAGMA page_count').fetchone()[0] - conn.execute('PRAGMA freelist_count').fetchone()[0]


def _convert(conn, start, page_size):
    candidates = conn.execute('''SELECT rowid,digest,raw_bytes,length(payload),substr(payload,1,4)
        FROM archive_blobs WHERE rowid>? ORDER BY rowid LIMIT ?''', (start, _MAX_ROWS)).fetchall()
    if not candidates:
        return None
    rows = []
    total = 0
    end = start
    for rowid, digest, size, packed_size, prefix in candidates:
        if 0 < size <= _MAX_MEMBER and prefix != PREFIX:
            if total + size > _MAX_FRAME:
                break
            rows.append((rowid, digest, size, packed_size))
            total += size
        end = rowid
    saved = 0
    converted = 0
    if len(rows) > 1:
        cache = {}
        pieces = []
        for _, digest, size, _ in rows:
            piece = _load_blob(conn, digest, cache)
            if len(piece) != size:
                raise RuntimeError('Archive member size mismatch; original retained')
            pieces.append(piece)
        raw = b''.join(pieces)
        payload = lzma.compress(raw, preset=0)
        identity = conn.execute('SELECT coalesce(max(id),0)+1 FROM archive_frames').fetchone()[0]
        prefix = PREFIX + str(identity).encode('ascii') + b':'
        pointers = []
        offset = 0
        for rowid, digest, size, _ in rows:
            pointers.append((rowid, digest, prefix+str(offset).encode('ascii'), size))
            offset += size
        gain = sum(row[3] for row in rows) - len(payload) - sum(len(row[2]) for row in pointers) - 64
        if gain >= 2*page_size:
            # Shortening rows with UPDATE left nearly empty B-tree leaves. Remove
            # the adjacent original cells together so SQLite can merge those pages,
            # then restore every key and rowid within the same writer transaction.
            before = _occupied_pages(conn)
            conn.execute('SAVEPOINT frame_layout')
            keys = [row[0] for row in pointers]
            marks = ','.join('?' for _ in keys)
            conn.execute(f'DELETE FROM archive_blobs WHERE rowid IN ({marks})', keys)
            conn.executemany('INSERT INTO archive_blobs(rowid,digest,payload,raw_bytes) VALUES(?,?,?,?)', pointers)
            conn.execute('INSERT INTO archive_frames VALUES(?,?,?,?,?)',
                         (identity, payload, total, hashlib.sha256(raw).digest(), len(rows)))
            pages_saved = before - _occupied_pages(conn)
            if pages_saved <= 0:
                conn.execute('ROLLBACK TO frame_layout')
            else:
                for (_,digest,_,_), original in zip(rows, pieces):
                    if _load_blob(conn, digest, cache) != original:
                        raise RuntimeError('Archive frame readback mismatch; original retained')
                saved, converted = pages_saved*page_size, len(rows)
            conn.execute('RELEASE frame_layout')
    conn.execute('INSERT OR REPLACE INTO archive_meta VALUES(?,?)', (_CURSOR, str(end)))
    return end, converted, saved


def pack_archive_frames(store, *, budget_seconds=2, max_frames=160):
    """One small transaction per frame. Advance the cursor even past incompressible rows."""
    report = {'converted': 0, 'bytes_saved': 0, 'can_continue': False}
    if not store.path.is_file():
        return report
    deadline = time.monotonic()+budget_seconds
    try:
        with archive_write_lock(store.path), closing(store._connect_rw()) as conn:
            if not _has_table(conn, 'archive_meta') or not _has_table(conn, 'archive_blobs'):
                return report
            page = conn.execute('PRAGMA page_size').fetchone()[0]
            conn.execute(f'PRAGMA max_page_count={max(1, store.max_bytes // page)}').fetchall()
            previous = conn.execute('SELECT value FROM archive_meta WHERE key=?', (_CURSOR,)).fetchone()
            start = int(previous[0]) if previous else 0
            last = conn.execute('SELECT coalesce(max(rowid),0) FROM archive_blobs').fetchone()[0]
            if start >= last:
                return report
            with conn:
                conn.execute('BEGIN IMMEDIATE')
                columns = conn.execute('PRAGMA table_xinfo(archive_blobs)').fetchall()
                custom = conn.execute("SELECT 1 FROM sqlite_master WHERE type='trigger' AND tbl_name='archive_blobs' AND name!='archive_frame_member_deleted' LIMIT 1").fetchone()
                if custom or [r[1] for r in columns] != ['digest','payload','raw_bytes']:
                    return {**report, 'status': 'unsupported_schema'}
                _ensure_schema(conn)
            for _ in range(max_frames):
                with conn:
                    conn.execute('BEGIN IMMEDIATE')
                    result = _convert(conn, start, page)
                if result is None:
                    break
                start, count, gain = result
                report['converted'] += count
                report['bytes_saved'] += gain
                if start >= last or time.monotonic() >= deadline:
                    break
            report.update(cursor=start, can_continue=start < last)
    except BlockingIOError:
        report.update(status='writer_busy', can_continue=True)
    except sqlite3.OperationalError as exc:
        code = getattr(exc, 'sqlite_errorcode', 0) & 0xff
        if code not in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED, sqlite3.SQLITE_FULL):
            raise
        report.update(status='capacity' if code == sqlite3.SQLITE_FULL else 'writer_busy',
                      can_continue=code != sqlite3.SQLITE_FULL)
    return report
