"""Offline, lossless packing of old meeting text. Preview by default."""
import argparse
from contextlib import closing
from datetime import datetime, timezone
import json
from pathlib import Path
import sqlite3
import sys
import time

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT.parent))
from sovereign_hall.services.compressed_json import pack_text, unpack_text
from sovereign_hall.services.metabolism import MetabolismWorker, ensure_schema
from sovereign_hall.services.storage_archive import MaintenanceLock, consistent_backup


def pack_old_meetings(conn, *, apply):
    """Use only closed parents and preserve every eligible cell's UTF-8 bytes."""
    report = {'meetings': 0, 'fields': 0, 'bytes_saved_in_fields': 0}
    last_rowid = 0
    while True:
        rows = conn.execute('''SELECT m.rowid,m.discussion,m.vote_details,m.action_items FROM meetings m
            JOIN research_rounds r ON r.id=m.round_id WHERE m.rowid>? AND r.status IN ('completed','failed')
            AND datetime(r.completed_at)<datetime('now','-14 days') ORDER BY m.rowid LIMIT 100''', (last_rowid,)).fetchall()
        if not rows:
            return report
        with conn:
            for rowid, *original in rows:
                last_rowid = rowid
                stored = list(original)
                for index, text in enumerate(original):
                    if not isinstance(text, str) or len(text.encode()) < 256:
                        continue
                    packed = pack_text(text)
                    if packed is None:
                        continue
                    if unpack_text(packed) != text:
                        raise RuntimeError(f'Lossless packing failed for meeting row {rowid}')
                    stored[index] = packed
                    report['fields'] += 1
                    report['bytes_saved_in_fields'] += len(text.encode()) - len(packed)
                if stored != original:
                    report['meetings'] += 1
                    if apply:
                        updated = conn.execute('''UPDATE meetings SET discussion=?,vote_details=?,action_items=? WHERE rowid=?
                            AND discussion IS ? AND vote_details IS ? AND action_items IS ?''', (*stored, rowid, *original))
                        if updated.rowcount != 1:
                            raise RuntimeError('Meeting changed during packing')


def pack_history(path, *, apply=False, backup_dir=None):
    path = Path(path).resolve()
    with closing(sqlite3.connect(path.as_uri() + '?mode=ro', uri=True)) as conn:
        plan = pack_old_meetings(conn, apply=False)
        pending = None
        if conn.execute("SELECT 1 FROM sqlite_master WHERE name='metabolism_state'").fetchone():
            pending = conn.execute("SELECT value FROM metabolism_state WHERE key='transcript_pack_backup'").fetchone()
    if not apply or (not plan['meetings'] and not pending):
        return {**plan, 'applied': False}
    stamp = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')
    backup = Path(backup_dir or path.parent/'storage_backups') / f'{path.stem}_before_transcript_pack_{stamp}.db'
    with MaintenanceLock(path.parent/'run_discussion.lock'):
        if pending:
            backup = Path(pending[0])
            if not backup.is_file():
                raise FileNotFoundError(backup)
        else:
            consistent_backup(path, backup)
        with closing(sqlite3.connect(path.as_uri() + '?mode=rw', uri=True)) as conn:
            ensure_schema(conn)
            with conn:
                conn.execute('INSERT OR REPLACE INTO metabolism_state VALUES (?,?)',
                             ('transcript_pack_backup', str(backup.resolve())))
            report = pack_old_meetings(conn, apply=True)
            # Invoke the existing verified turn packer alone. No retention or forgetting pass.
            packer = MetabolismWorker(path, None, {'mode': 'enforce'})
            turn_count = 0
            cursor = None
            while True:
                batch = packer.rule_pack_turns(conn, time.monotonic() + 15)
                turn_count += batch['turns']
                if batch.get('cursor') is None or batch['cursor'] == cursor:
                    break
                cursor = batch['cursor']
            # Use SQLite's own transaction and keep the live filename and journal mode.
            conn.execute('VACUUM')
            conn.execute('PRAGMA wal_checkpoint(TRUNCATE)').fetchall()
            if conn.execute('PRAGMA quick_check').fetchone() != ('ok',):
                raise RuntimeError('Packed database integrity check failed')
            with conn:
                conn.execute("DELETE FROM metabolism_state WHERE key='transcript_pack_backup'")
    return {**report, 'applied': True, 'packed_turns': turn_count, 'backup': str(backup), 'main_bytes': path.stat().st_size}


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--db', type=Path, default=ROOT/'data/sovereign_hall.db')
    parser.add_argument('--backup-dir', type=Path)
    parser.add_argument('--apply', action='store_true')
    args = parser.parse_args()
    print(json.dumps(pack_history(args.db, apply=args.apply, backup_dir=args.backup_dir), indent=2))
