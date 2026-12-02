"""Losslessly share batch members already present in the research archive."""
from __future__ import annotations

from contextlib import closing
import hashlib
import sqlite3
import time
from typing import NamedTuple
import zlib

from .storage_archive import ArchiveStore, _meta, archive_write_lock, canonical_bytes, content_hash

_CURSOR = 'shared_batch_rowid_v1'
_MAX_RAW_BYTES = 8 * 1024**2


class BatchPlan(NamedTuple):
    root: str
    payload: bytes
    raw_bytes: int
    dependencies: set[str]


def shared_batch_plan(conn, original, flat_size, raw_bytes, page_size):
    if (raw_bytes > _MAX_RAW_BYTES or flat_size < 2 * page_size or not isinstance(original, dict)
            or set(original) != {'members'} or not isinstance(original['members'], dict)
            or len(original['members']) > 1024):
        return None
    refs, inline = {}, {}
    for name, member in original['members'].items():
        digest = content_hash(member)
        shared = conn.execute('''SELECT 1 FROM blob_refs JOIN archive_blobs USING(digest)
            WHERE digest=? AND refs>0''', (digest,)).fetchone()
        if shared:
            refs[name] = digest
        else:
            inline[name] = member
    if not refs:
        return None
    raw = canonical_bytes({'inline': inline, 'refs': refs})
    payload = zlib.compress(raw, 6)
    if flat_size - len(payload) < 2 * page_size:
        return None
    return BatchPlan(hashlib.sha256(raw).hexdigest(), payload, len(raw), set(refs.values()))


def _share_one(conn, key, revision, old_root, page_size):
    # Only a sole, fully counted flat root can be replaced in-place. Its pages
    # are reused in the same transaction, even at the archive's page limit.
    old = conn.execute('''SELECT refs,length(payload),raw_bytes FROM blob_refs
        JOIN archive_blobs USING(digest) WHERE digest=?''', (old_root,)).fetchone()
    if old is None or old[0] != 1 or old[2] > _MAX_RAW_BYTES or old_root != revision:
        return 0
    original = ArchiveStore._read_record(conn, 'payload_batch', key, revision)
    plan = shared_batch_plan(conn, original, old[1], old[2], page_size)
    if plan is None:
        return 0

    conn.execute('DELETE FROM archive_blobs WHERE digest=?', (old_root,))
    conn.execute('DELETE FROM blob_refs WHERE digest=?', (old_root,))
    conn.execute('INSERT OR IGNORE INTO archive_blobs VALUES(?,?,?)', (plan.root, plan.payload, plan.raw_bytes))
    conn.executemany('''INSERT INTO blob_refs VALUES(?,1) ON CONFLICT(digest)
                        DO UPDATE SET refs=refs+1''', [(d,) for d in plan.dependencies | {plan.root}])
    conn.execute("UPDATE cas_records SET root_hash=?,format=4 WHERE kind='payload_batch' AND record_key=? AND revision=?",
                 (plan.root, key, revision))
    descriptor = zlib.compress(canonical_bytes({'root': plan.root, 'format': 4}), 9)
    conn.execute("UPDATE records SET payload=? WHERE kind='payload_batch' AND record_key=? AND revision=?",
                 (descriptor, key, revision))
    # Verify member contents, full graph and the original revision through the
    # same reader that services historic locators before releasing the old pages.
    restored = ArchiveStore._read_record(conn, 'payload_batch', key, revision)
    if canonical_bytes(restored) != canonical_bytes(original):
        raise RuntimeError('Batch round trip failed; original retained')
    return old[1] - len(plan.payload)


def share_archived_batch_members(store: ArchiveStore, *, limit=24, budget_seconds=2.5):
    """Resume under the archive owner lock. Commit one verified record and cursor at a time."""
    report = {'scanned': 0, 'converted': 0, 'payload_bytes_saved': 0, 'can_continue': False}
    if not store.path.is_file():
        return report
    deadline = time.monotonic() + budget_seconds
    try:
        with archive_write_lock(store.path), closing(store._connect_rw()) as conn:
            meta = _meta(conn)
            if meta.get('refs_complete') != '1':
                return report
            page_size = conn.execute('PRAGMA page_size').fetchone()[0]
            conn.execute(f'PRAGMA max_page_count={max(1, store.max_bytes // page_size)}').fetchall()
            rows = conn.execute('''SELECT r.rowid,r.record_key,r.revision,c.root_hash FROM records r
                JOIN cas_records c USING(kind,record_key,revision) WHERE r.kind='payload_batch'
                AND r.rowid>? AND c.format=1 AND r.raw_bytes<=? ORDER BY r.rowid LIMIT ?''',
                (int(meta.get(_CURSOR, 0)), _MAX_RAW_BYTES, limit + 1)).fetchall()
            for rowid, key, revision, root in rows[:limit]:
                if report['scanned'] and time.monotonic() >= deadline:
                    break
                with conn:
                    conn.execute('BEGIN IMMEDIATE')
                    saved = _share_one(conn, key, revision, root, page_size)
                    conn.execute('INSERT OR REPLACE INTO archive_meta VALUES(?,?)', (_CURSOR, str(rowid)))
                report['scanned'] += 1
                report['converted'] += int(saved > 0)
                report['payload_bytes_saved'] += saved
            report['can_continue'] = report['scanned'] < len(rows)
            if report['converted'] and conn.execute('PRAGMA auto_vacuum').fetchone()[0] == 2:
                conn.execute('PRAGMA incremental_vacuum(512)').fetchall()
    except BlockingIOError:
        report.update(status='writer_busy', can_continue=True)
    except sqlite3.OperationalError as exc:
        if getattr(exc, 'sqlite_errorcode', 0) & 0xff not in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
            raise
        report.update(status='writer_busy', can_continue=True)
    return report
