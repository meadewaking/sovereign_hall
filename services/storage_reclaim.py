"""Bounded page reclamation and lossless repacking of fragmented payload tables."""
from __future__ import annotations

import sqlite3
import time


def reclaim_pages(db_path, *, limit=8192, budget_seconds=2):
    conn=sqlite3.connect(db_path,timeout=.1)
    report={'pages_reclaimed':0,'can_continue':False}
    try:
        before=conn.execute('PRAGMA freelist_count').fetchone()[0]
        if before and conn.execute('PRAGMA auto_vacuum').fetchone()[0]==2:
            deadline=time.monotonic()+budget_seconds
            conn.execute('BEGIN IMMEDIATE')
            while report['pages_reclaimed']<min(limit,before) and time.monotonic()<deadline:
                conn.execute('PRAGMA incremental_vacuum(1)').fetchall()
                current=conn.execute('PRAGMA freelist_count').fetchone()[0]
                released=before-current
                if released<=report['pages_reclaimed']:
                    break
                report['pages_reclaimed']=released
            conn.commit()
        report['wal_checkpoint']=list(conn.execute('PRAGMA wal_checkpoint(TRUNCATE)').fetchone())
        report['free_pages_after']=conn.execute('PRAGMA freelist_count').fetchone()[0]
        report['can_continue']=report['free_pages_after']>0 or report['wal_checkpoint'][0]!=0
    except sqlite3.OperationalError as exc:
        conn.rollback()
        if 'locked' not in str(exc):
            raise
        report.update(status='writer_busy',can_continue=True)
    finally:
        conn.close()
    return report


# Frozen decision tables (metabolism.FROZEN_TABLES) are never rewritten, not even verbatim.
PAYLOAD_TABLES = ('round_events', 'reflection_summary', 'committee_turns', 'research_stage_diagnostics',
                  'documents')


def _cycle_plan(conn, table):
    """(rowid alias or None) for a rowid table whose deletes have no side effects, else False."""
    sql = conn.execute("SELECT sql FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone()
    if not sql or 'WITHOUT ROWID' in sql[0].upper():
        return False
    if conn.execute("SELECT 1 FROM sqlite_master WHERE type='trigger' AND tbl_name=?", (table,)).fetchone():
        return False
    # Inbound foreign keys are safe: enforcement is off on this connection, so no
    # cascade fires, and the same transaction restores every key verbatim.
    keys = [row[1:3] for row in conn.execute(f'PRAGMA table_info("{table}")') if row[5]]
    return keys[0][0] if len(keys) == 1 and keys[0][1].upper() == 'INTEGER' else None


def _reindex_sparse(conn, deadline_seconds, report):
    """Rebuild the sparsest index densely; one index per call, hourly survey."""
    state = conn.execute("SELECT completed_at FROM payload_repack_progress WHERE table_name='index:*'").fetchone()
    if state and time.time()-state[0] < 3600:
        return
    names = [row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='index'")]
    # dbstat constrained by name walks only that index, never the tables.
    candidates = sorted(((name, *conn.execute('SELECT coalesce(sum(pgsize),0),coalesce(sum(unused),0) FROM dbstat '
                                              'WHERE name=?', (name,)).fetchone()) for name in names),
                        key=lambda item: -item[2])
    for name, size, unused in candidates:
        if size < 1024**2 or size > 128*1024**2 or (unused < size*.2 and unused < 4*1024**2):
            continue
        done = conn.execute('SELECT completed_at FROM payload_repack_progress WHERE table_name=?',
                            ('index:'+name,)).fetchone()
        if done and time.time()-done[0] < 3600:
            continue
        # A rebuild cannot be split; it is cheap (~25 MiB/s) and bounded by size.
        deadline = time.monotonic()+deadline_seconds
        conn.set_progress_handler(lambda: int(time.monotonic() >= deadline), 2000)
        try:
            conn.execute('BEGIN IMMEDIATE')
            conn.execute('REINDEX "{}"'.format(name.replace('"', '""')))
            conn.execute('INSERT OR REPLACE INTO payload_repack_progress VALUES(?,0,0,?)', ('index:'+name, time.time()))
            conn.commit()
        except sqlite3.OperationalError as exc:
            conn.rollback()
            if 'interrupted' not in str(exc):
                raise
            # Too large for one pause: do not retry it every step.
            conn.execute('INSERT OR REPLACE INTO payload_repack_progress VALUES(?,0,0,?)', ('index:'+name, time.time()))
            conn.commit()
            report.update(status='retry', index=name, can_continue=True)
            return
        finally:
            conn.set_progress_handler(None, 0)
        report.update(status='reindexed', index=name, bytes_unused=int(unused), can_continue=True)
        return
    conn.execute("INSERT OR REPLACE INTO payload_repack_progress VALUES('index:*',0,0,?)", (time.time(),))
    conn.commit()


def repack_payload_table(db_path, *, budget_seconds=4, batch_rows=200, max_batches=1000, reindex=False):
    """Rebalance sparse leaves in bounded transactions, keeping every original row.

    Deleting and reinserting a short rowid range lets SQLite merge sparse leaves.
    No reader sees a missing row: both writes and the exact row comparison share
    one transaction. Application triggers disallow this operation. A durable
    cursor makes interruption/restart safe and inexpensive. With ``reindex``,
    once every table is dense the sparsest index is rebuilt.
    """
    conn = sqlite3.connect(db_path, timeout=.1)
    conn.execute('PRAGMA foreign_keys=OFF')
    report = {'status': 'dense', 'table': None, 'rows_repacked': 0, 'can_continue': False}
    batch_rows = max(1, min(400, int(batch_rows)))
    try:
        conn.execute('''CREATE TABLE IF NOT EXISTS payload_repack_progress (
            table_name TEXT PRIMARY KEY, last_id INTEGER NOT NULL,
            ceiling_id INTEGER NOT NULL, completed_at REAL NOT NULL DEFAULT 0)''')
        conn.commit()
        # Tables whose payloads metabolism clears in place leave the sparsest leaves.
        for table in PAYLOAD_TABLES:
            if not conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone():
                continue
            state = conn.execute('SELECT last_id,ceiling_id,completed_at FROM payload_repack_progress WHERE table_name=?', (table,)).fetchone()
            if state and state[2] and time.time()-state[2] < 3600:
                continue
            alias = _cycle_plan(conn, table)
            if alias is False:
                continue
            if not state or state[2]:
                unused, size = conn.execute('SELECT coalesce(sum(unused),0),coalesce(sum(pgsize),0) FROM dbstat WHERE name=?', (table,)).fetchone()
                if size < 1024**2 or (unused < size*.25 and unused < 8*1024**2):
                    # dbstat walks the whole table; remember the verdict like a finished pass.
                    conn.execute('INSERT OR REPLACE INTO payload_repack_progress VALUES(?,0,0,?)', (table, time.time()))
                    conn.commit()
                    continue
                ceiling = conn.execute(f'SELECT coalesce(max(rowid),0) FROM {table}').fetchone()[0]
                conn.execute('INSERT OR REPLACE INTO payload_repack_progress VALUES(?,?,?,0)', (table, 0, ceiling))
                conn.commit()
            report.update(table=table, status='repacking', can_continue=True)
            # Read-only discovery does not consume the write-operation budget.
            deadline = time.monotonic()+budget_seconds
            columns = [row[1] for row in conn.execute(f'PRAGMA table_info("{table}")')]
            quoted = ','.join('"{}"'.format(c.replace('"', '""')) for c in columns)
            # Implicit rowids are restored explicitly; an alias column carries it already.
            select = f'SELECT rowid,{quoted} FROM {table}'
            insert = (f'INSERT INTO {table}({quoted}) VALUES(' if alias else f'INSERT INTO {table}(rowid,{quoted}) VALUES(?,'
                      ) + ','.join('?' for _ in columns) + ')'
            for _ in range(max_batches):
                if time.monotonic() >= deadline:
                    break
                conn.set_progress_handler(lambda: int(time.monotonic() >= deadline), 2000)
                conn.execute('BEGIN IMMEDIATE')
                last, ceiling, completed = conn.execute('SELECT last_id,ceiling_id,completed_at FROM payload_repack_progress WHERE table_name=?', (table,)).fetchone()
                if completed:
                    conn.rollback()
                    report.update(status='repacked', can_continue=True)
                    break
                rows = conn.execute(f'{select} WHERE rowid>? AND rowid<=? ORDER BY rowid LIMIT ?', (last, ceiling, batch_rows)).fetchall()
                if not rows:
                    conn.execute('UPDATE payload_repack_progress SET completed_at=? WHERE table_name=?', (time.time(), table))
                    conn.commit()
                    report.update(status='repacked', can_continue=True)
                    break
                ids = [row[0] for row in rows]
                placeholders = ','.join('?' for _ in ids)
                conn.execute(f'DELETE FROM {table} WHERE rowid IN ({placeholders})', ids)
                conn.executemany(insert, [row[1:] if alias else row for row in rows])
                restored = conn.execute(f'{select} WHERE rowid IN ({placeholders}) ORDER BY rowid', ids).fetchall()
                if restored != rows:
                    raise RuntimeError('Payload repack verification failed; original retained')
                conn.execute('UPDATE payload_repack_progress SET last_id=? WHERE table_name=?', (ids[-1], table))
                conn.commit()
                report['rows_repacked'] += len(rows)
                conn.set_progress_handler(None, 0)
                # Yield the writer between batches, including to other processes.
                time.sleep(.005)
            break
        else:
            if reindex:
                _reindex_sparse(conn, max(10.0, budget_seconds), report)
    except sqlite3.OperationalError as exc:
        conn.set_progress_handler(None, 0)
        conn.rollback()
        if 'locked' in str(exc) or 'interrupted' in str(exc):
            report.update(status='retry', can_continue=True)
        else:
            raise
    finally:
        conn.close()
    return report
