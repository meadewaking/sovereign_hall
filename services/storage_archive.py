"""Lossless, content-addressed archives in one dense SQLite file.

Archives are independent of LLM summaries. Every write is read back and hashed
before its locator can be used to evict a hot payload. No persistent workers.
"""
from __future__ import annotations

import base64
import hashlib
import json
import re
from pathlib import Path
import sqlite3
import time
import zlib
from contextlib import contextmanager


@contextmanager
def archive_write_lock(path):
    """Serialize short-lived writers and generation replacement, across processes."""
    import fcntl
    path = Path(path).resolve()
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.with_suffix(path.suffix + '.lock').open('a+b') as handle:
        # Never block the owner thread behind a long archive generation job.
        fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            yield
        finally:
            fcntl.flock(handle, fcntl.LOCK_UN)


class MaintenanceLock:
    """Use the runner's actual lock, closing the PID-check/startup race."""
    def __init__(self, path: Path):
        self.path = path
        self.handle = None

    def __enter__(self):
        import fcntl
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.handle = self.path.open('a+')
        try:
            fcntl.flock(self.handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            self.handle.close()
            self.handle = None
            raise RuntimeError('Research runner or another maintenance process holds the lock') from None
        return self

    def __exit__(self, *_):
        import fcntl
        if self.handle:
            fcntl.flock(self.handle.fileno(), fcntl.LOCK_UN)
            self.handle.close()
            self.handle = None


def _encode(value):
    if isinstance(value, bytes):
        return {"$binary": base64.b64encode(value).decode("ascii")}
    if isinstance(value, dict):
        return {k: _encode(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_encode(v) for v in value]
    return value


def _decode(value):
    if isinstance(value, dict):
        if set(value) == {"$binary"}:
            return base64.b64decode(value["$binary"], validate=True)
        return {k: _decode(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_decode(v) for v in value]
    return value


def canonical_bytes(value) -> bytes:
    return json.dumps(_encode(value), sort_keys=True, ensure_ascii=False,
                      separators=(",", ":"), allow_nan=False).encode("utf-8")


def content_hash(value) -> str:
    return hashlib.sha256(canonical_bytes(value)).hexdigest()


class ArchiveForgotten(RuntimeError):
    """The record was deliberately forgotten by storage metabolism.

    Callers that hydrate raw text treat this as "distilled away" rather than
    corruption: the hot skeleton and digest remain authoritative.
    """

    def __init__(self, kind, key, revision, reason=None, replaced_by=None):
        super().__init__(f'Archive record forgotten ({reason or "metabolism"}); original unavailable')
        self.kind, self.key, self.revision = kind, key, revision
        self.reason, self.replaced_by = reason, replaced_by


_REVISION_RE = re.compile(rb'"revision"\s*:\s*"([0-9a-f]{64})"')


def _has_table(conn, name):
    return conn.execute("SELECT 1 FROM sqlite_master WHERE name=?", (name,)).fetchone() is not None


def _ensure_forget_schema(conn):
    # Created lazily (only in archives that metabolize), so archives that are
    # repacked by archive_repack keep their strict table allowlist.
    conn.execute('CREATE TABLE IF NOT EXISTS blob_refs(digest TEXT PRIMARY KEY, refs INTEGER NOT NULL) WITHOUT ROWID')
    conn.execute('CREATE TABLE IF NOT EXISTS archive_tombstones('
                 'kind TEXT NOT NULL, record_key TEXT NOT NULL, revision TEXT NOT NULL, '
                 'reason TEXT NOT NULL, replaced_by TEXT, raw_bytes INTEGER, forgotten_at TEXT NOT NULL, '
                 'PRIMARY KEY(kind,record_key,revision)) WITHOUT ROWID')
    conn.execute('CREATE TABLE IF NOT EXISTS archive_meta(key TEXT PRIMARY KEY, value TEXT) WITHOUT ROWID')


def _meta(conn):
    if not _has_table(conn, 'archive_meta'):
        return {}
    return dict(conn.execute('SELECT key,value FROM archive_meta'))


def _refs_counted(meta, rowid):
    """Whether this record's blobs are (or will be, by put) in blob_refs.

    Backfill walks rowids (cursor, boundary]; records outside that window are
    maintained incrementally by put/forget. Never decrement an uncounted record.
    """
    if not meta or 'refs_boundary' not in meta:
        return False
    if meta.get('refs_complete') == '1':
        return True
    return rowid > int(meta['refs_boundary']) or rowid <= int(meta.get('refs_cursor', 0))


def _load_blob(conn, digest, dictionary_cache=None):
    record = conn.execute('SELECT payload,raw_bytes FROM archive_blobs WHERE digest=?', (digest,)).fetchone()
    if record is None:
        raise RuntimeError('Missing archive blob; restore unavailable')
    from .archive_dictionary import PREFIX, _dictionary, decode
    from .archive_frames import PREFIX as FRAME_PREFIX, read_member
    cache = {} if dictionary_cache is None else dictionary_cache
    if record[0].startswith(FRAME_PREFIX):
        raw = read_member(conn, record[0], record[1], cache)
    elif record[0].startswith(PREFIX):
        if 'dictionary' not in cache:
            cache['dictionary'] = _dictionary(conn)
        raw = decode(record[0], record[1], cache['dictionary'])
    else:
        raw = zlib.decompress(record[0])
    if hashlib.sha256(raw).hexdigest() != digest:
        raise RuntimeError('Archive blob checksum mismatch; restore refused')
    return raw


def _record_digests(conn, root, fmt):
    """Distinct blob digests reachable from one record (equals _blob_plan keys)."""
    found = {root}
    if fmt == 2:
        stack = [root]
        while stack:
            manifest = json.loads(_load_blob(conn, stack.pop()))
            for refs in manifest.get('collections', {}).values():
                found.update(ref for ref in refs if isinstance(ref, str))
            for ref in manifest.get('objects', {}).values():
                found.add(ref)
                stack.append(ref)
    elif fmt == 4:
        # Batch members share existing CAS blobs with other records. A record
        # owns one reference per distinct digest, even for repeated members.
        found.update(json.loads(_load_blob(conn, root))['refs'].values())
    return found


def _utc_now():
    from datetime import datetime, timezone
    return datetime.now(timezone.utc).isoformat()


class ArchiveStore:
    def __init__(self, path: str | Path, max_bytes: int = 1024**3):
        self.path = Path(path).resolve()
        self.max_bytes = max_bytes

    def put(self, kind: str, key: str, value) -> dict:
        return self._put(kind, key, value)

    @staticmethod
    def _blob_plan(kind, value):
        """A round is a small manifest; immutable rows are shared across rounds."""
        blobs = {}
        def blob(item):
            raw = canonical_bytes(item)
            digest = hashlib.sha256(raw).hexdigest()
            blobs[digest] = (zlib.compress(raw, 9), len(raw))
            return digest
        if kind in ('round', 'research_memory') and isinstance(value, dict):
            shared = {'documents', 'committee_turns', 'report_conclusions', 'conclusions',
                      'reflection_summary', 'reflections', 'price_predictions', 'predictions',
                      'execution_intents', 'decisions'}
            def manifest(mapping):
                result = {'scalars': {}, 'collections': {}, 'objects': {}}
                for name, items in mapping.items():
                    if name == 'memory' and isinstance(items, dict):
                        result['objects'][name] = blob(manifest(items))
                    elif isinstance(items, list) and all(isinstance(i, dict) for i in items):
                        result['collections'][name] = [blob(item) if name in shared or
                            len(canonical_bytes(item))>=1024 else {'inline': item} for item in items]
                    else:
                        result['scalars'][name] = items
                return result
            return blob(manifest(value)), 2, blobs
        return blob(value), 1, blobs

    def _put(self, kind: str, key: str, value, *, rewrite_legacy=False) -> dict:
        with archive_write_lock(self.path):
            return self._put_unlocked(kind, key, value, rewrite_legacy=rewrite_legacy)

    def _put_unlocked(self, kind: str, key: str, value, *, rewrite_legacy=False) -> dict:
        raw = canonical_bytes(value)
        revision = hashlib.sha256(raw).hexdigest()
        packed = zlib.compress(raw, level=9)
        if not self.path.exists() and self.max_bytes < len(packed) + 65536:
            raise RuntimeError("Archive capacity exceeded; hot evidence retained")
        self.path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(self.path, timeout=5)
        try:
            conn.executescript("""
                PRAGMA synchronous=FULL;
                CREATE TABLE IF NOT EXISTS records(
                    kind TEXT NOT NULL, record_key TEXT NOT NULL,
                    revision TEXT NOT NULL, payload BLOB NOT NULL,
                    raw_bytes INTEGER NOT NULL,
                    PRIMARY KEY(kind,record_key,revision)
                );
                CREATE VIRTUAL TABLE IF NOT EXISTS document_search
                    USING fts5(content, content='', tokenize='trigram');
                CREATE TABLE IF NOT EXISTS archive_blobs(
                    digest TEXT PRIMARY KEY, payload BLOB NOT NULL, raw_bytes INTEGER NOT NULL
                );
                CREATE TABLE IF NOT EXISTS cas_records(
                    kind TEXT NOT NULL, record_key TEXT NOT NULL, revision TEXT NOT NULL,
                    root_hash TEXT NOT NULL, format INTEGER NOT NULL,
                    PRIMARY KEY(kind,record_key,revision)
                ) WITHOUT ROWID;
                CREATE TABLE IF NOT EXISTS memory_index(
                    kind TEXT NOT NULL, record_key TEXT NOT NULL, revision TEXT NOT NULL,
                    topic TEXT NOT NULL, layer TEXT NOT NULL, available_at TEXT NOT NULL,
                    PRIMARY KEY(kind,record_key,revision)
                ) WITHOUT ROWID;
                CREATE INDEX IF NOT EXISTS idx_cold_memory_topic_time
                    ON memory_index(topic,available_at);
            """)
            page_size = conn.execute("PRAGMA page_size").fetchone()[0]
            conn.execute(f"PRAGMA max_page_count={max(1, self.max_bytes // page_size)}")
            conn.execute("BEGIN IMMEDIATE")
            exists = conn.execute(
                "SELECT rowid FROM records WHERE kind=? AND record_key=? AND revision=?",
                (kind, key, revision),
            ).fetchone()
            cas = conn.execute('SELECT 1 FROM cas_records WHERE kind=? AND record_key=? AND revision=?',
                               (kind, key, revision)).fetchone()
            added_bytes = 0
            if not exists or (rewrite_legacy and not cas):
                root_hash, format_version, blobs = self._blob_plan(kind, value)
                dependencies = set(blobs)
                if kind == 'payload_batch' and _meta(conn).get('refs_complete') == '1':
                    from .archive_batch_storage import shared_batch_plan
                    plan = shared_batch_plan(conn, value, len(blobs[root_hash][0]), len(raw), page_size)
                    if plan is not None:
                        root_hash, format_version = plan.root, 4
                        blobs = {root_hash: (plan.payload, plan.raw_bytes)}
                        dependencies = plan.dependencies | {root_hash}
                missing = {digest: data for digest, data in blobs.items()
                           if not conn.execute('SELECT 1 FROM archive_blobs WHERE digest=?', (digest,)).fetchone()}
                descriptor = canonical_bytes({'root': root_hash, 'format': format_version})
                packed = zlib.compress(descriptor, 9)
                # Reserve space for indexes as well as the compressed payload.
                additional = len(packed) + 65536 + sum(len(data[0])+4096 for data in missing.values())
                if kind == "document" and not exists:
                    additional += len(str(value.get("content") or "").encode("utf-8")) * 4
                free = conn.execute('PRAGMA freelist_count').fetchone()[0]*page_size
                if self.path.stat().st_size-free + additional > self.max_bytes:
                    raise RuntimeError("Archive capacity exceeded; hot evidence retained")
                for digest, (payload, raw_bytes) in missing.items():
                    conn.execute('INSERT INTO archive_blobs VALUES (?,?,?)', (digest, payload, raw_bytes))
                    added_bytes += len(payload)
                if exists:
                    conn.execute('UPDATE records SET payload=? WHERE kind=? AND record_key=? AND revision=?',
                                 (packed, kind, key, revision))
                else:
                    cursor = conn.execute('INSERT INTO records VALUES (?,?,?,?,?)',
                                          (kind, key, revision, packed, len(raw)))
                conn.execute('INSERT INTO cas_records VALUES (?,?,?,?,?)',
                             (kind, key, revision, root_hash, format_version))
                if kind == "document" and not exists:
                    conn.execute("INSERT INTO document_search(rowid,content) VALUES (?,?)",
                                 (cursor.lastrowid, str(value.get("content") or "")))
                added_bytes += len(packed)
                if _has_table(conn, 'blob_refs'):
                    rowid = exists[0] if exists else cursor.lastrowid
                    if _refs_counted(_meta(conn), rowid):
                        conn.executemany('INSERT INTO blob_refs VALUES (?,1) ON CONFLICT(digest) '
                                         'DO UPDATE SET refs=refs+1', [(d,) for d in dependencies])
                if _has_table(conn, 'archive_tombstones'):
                    conn.execute('DELETE FROM archive_tombstones WHERE kind=? AND record_key=? AND revision=?',
                                 (kind, key, revision))
                # Verify the entire reconstructed graph inside the transaction.
                if canonical_bytes(self._read_record(conn, kind, key, revision)) != raw:
                    raise RuntimeError('Archive restore verification failed; hot evidence retained')
            if kind in ('research_memory', 'memory_unit'):
                conn.execute('INSERT OR IGNORE INTO memory_index VALUES (?,?,?,?,?,?)',
                    (kind, key, revision, str(value.get('topic') or ''),
                     str(value.get('layer') or 'episodic'), str(value.get('available_at') or '')))
            conn.commit()
        except BaseException:
            conn.rollback()
            raise
        finally:
            conn.close()
        locator = {"archive_path": str(self.path), "kind": kind, "key": key,
                   "revision": revision, "raw_bytes": len(raw), "packed_bytes": added_bytes}
        if canonical_bytes(self.read(locator)) != raw:
            raise RuntimeError("Archive restore verification failed; hot evidence retained")
        return locator

    @staticmethod
    def _read_record(conn, kind, key, revision, *, block_cache=None):
        row = conn.execute('SELECT payload FROM records WHERE kind=? AND record_key=? AND revision=?',
                           (kind, key, revision)).fetchone()
        if row is None:
            if _has_table(conn, 'archive_tombstones'):
                stone = conn.execute('SELECT reason,replaced_by FROM archive_tombstones '
                                     'WHERE kind=? AND record_key=? AND revision=?', (kind, key, revision)).fetchone()
                if stone:
                    raise ArchiveForgotten(kind, key, revision, stone[0],
                                           json.loads(stone[1]) if stone[1] else None)
            raise RuntimeError('Missing archive record; restore unavailable')
        if conn.execute("SELECT 1 FROM sqlite_master WHERE name='packed_records'").fetchone():
            packed = conn.execute('SELECT block_hash,raw_offset,raw_bytes FROM packed_records '
                                  'WHERE kind=? AND record_key=? AND revision=?',
                                  (kind, key, revision)).fetchone()
            if packed:
                from .archive_repack import read_packed
                return read_packed(conn, packed, revision, row[0], block_cache)
        has_cas = conn.execute("SELECT 1 FROM sqlite_master WHERE name='cas_records'").fetchone()
        cas = conn.execute('SELECT root_hash,format FROM cas_records WHERE kind=? AND record_key=? AND revision=?',
                           (kind, key, revision)).fetchone() if has_cas else None
        if cas:
            descriptor = _decode(json.loads(zlib.decompress(row[0])))
            if descriptor != {'root': cas[0], 'format': cas[1]}:
                raise RuntimeError('Archive checksum mismatch; restore refused')
            dictionary_cache = {}
            def load(digest):
                return _decode(json.loads(_load_blob(conn, digest, dictionary_cache)))
            value = load(cas[0])
            if cas[1] == 2:
                def expand(manifest):
                    return {**manifest['scalars'], **{name: [load(ref) if isinstance(ref, str)
                            else ref['inline'] for ref in refs] for name, refs in manifest['collections'].items()},
                            **{name: expand(load(ref)) for name, ref in manifest.get('objects', {}).items()}}
                value = expand(value)
            elif cas[1] == 4 and kind == 'payload_batch':
                value = {'members': {**value['inline'], **{
                    name: load(digest) for name, digest in value['refs'].items()}}}
            elif cas[1] != 1:
                raise RuntimeError('Unsupported archive format; restore refused')
            raw = canonical_bytes(value)
        else:
            raw = zlib.decompress(row[0])
            value = _decode(json.loads(raw))
        if hashlib.sha256(raw).hexdigest() != revision:
            raise RuntimeError('Archive checksum mismatch; restore refused')
        return value

    @staticmethod
    def read(locator: dict):
        path = Path(locator['archive_path'])
        conn = sqlite3.connect(path.resolve().as_uri()+'?mode=ro', uri=True)
        try:
            # A physical encoding may change between two SELECTs. Read the
            # descriptor, roots, members and any tombstone from one generation.
            conn.execute('BEGIN')
            kind, key, revision = locator['kind'], locator['key'], locator['revision']
            for _hop in range(8):
                try:
                    value = ArchiveStore._read_record(conn, kind, key, revision)
                    break
                except ArchiveForgotten as forgotten:
                    # A compacted batch keeps every surviving member verbatim
                    # (member_hash still verifies), so member reads follow it.
                    if 'member' not in locator or not forgotten.replaced_by:
                        raise
                    replacement = forgotten.replaced_by
                    kind, key, revision = replacement['kind'], replacement['key'], replacement['revision']
            else:
                raise RuntimeError('Archive replacement chain too long')
            if 'member' in locator:
                if locator['kind'] != 'payload_batch':
                    raise RuntimeError('Invalid archive member selector')
                member = value.get('members', {}).get(locator['member'])
                if member is None and _has_table(conn, 'archive_tombstones'):
                    stone = conn.execute("SELECT reason FROM archive_tombstones WHERE kind='payload_member' "
                                         "AND record_key=? AND revision=?",
                                         (locator['member'], str(locator.get('member_hash')))).fetchone()
                    if stone:
                        raise ArchiveForgotten('payload_member', locator['member'],
                                               locator.get('member_hash'), stone[0])
                if (member is None or content_hash(member) != locator.get('member_hash')
                        or str(member.get('id')) != locator['member'].partition(':')[2]):
                    raise RuntimeError('Archive member checksum mismatch')
                return member
            return value
        finally:
            conn.close()

    def find_documents(self, query: str) -> list[tuple[str, str]]:
        if not self.path.exists():
            return []
        conn = sqlite3.connect(self.path.as_uri() + "?mode=ro", uri=True)
        try:
            conn.execute('BEGIN')
            if len(query) >= 3 and '%' not in query and '_' not in query:
                phrase = '"' + query.replace('"', '""') + '"'
                return conn.execute(
                    """SELECT r.record_key,r.revision FROM document_search f
                       JOIN records r ON r.rowid=f.rowid
                       WHERE document_search MATCH ? AND r.kind='document'""", (phrase,)
                ).fetchall()
            # Trigrams cannot index short queries. Preserve substring search
            # semantics by checking cold records rather than silently missing them.
            found = []
            for key, rev, payload in conn.execute(
                "SELECT record_key,revision,payload FROM records WHERE kind='document'"
            ):
                value = self._read_record(conn, 'document', key, rev)
                # Use SQLite itself for LIKE wildcard/case semantics.
                if conn.execute("SELECT ? LIKE ?", (str(value.get("content") or ""),
                                                     f"%{query}%")).fetchone()[0]:
                    found.append((key, rev))
            return found
        finally:
            conn.close()

    def find_memories(self, query: str, cutoff: str, *, kind='memory_unit', limit=40):
        if not self.path.exists():
            return []
        conn = sqlite3.connect(self.path.as_uri()+'?mode=ro', uri=True)
        try:
            conn.execute('BEGIN')
            if not conn.execute("SELECT 1 FROM sqlite_master WHERE name='memory_index'").fetchone():
                return []
            matches = conn.execute('''SELECT i.record_key,i.revision FROM memory_index i
                JOIN records r ON r.kind=i.kind AND r.record_key=i.record_key AND r.revision=i.revision
                WHERE i.kind=? AND i.topic=? AND i.available_at<=?
                ORDER BY i.available_at DESC,r.rowid DESC LIMIT ?''',
                (kind, query, cutoff, max(0, limit))).fetchall()
            return [self._read_record(conn, kind, key, revision) for key, revision in matches]
        finally:
            conn.close()

    def latest_memory_time(self, round_id):
        if not self.path.exists():
            return None
        conn = sqlite3.connect(self.path.as_uri()+'?mode=ro', uri=True)
        try:
            if not conn.execute("SELECT 1 FROM sqlite_master WHERE name='memory_index'").fetchone():
                return None
            prefix = round_id+':'
            return conn.execute('''SELECT max(available_at) FROM memory_index WHERE kind='research_memory'
                AND record_key>=? AND record_key<?''', (prefix,prefix+'\uffff')).fetchone()[0]
        finally:
            conn.close()

    def migrate_legacy(self, *, limit=20, budget_seconds=2):
        """Resumable in-place conversion; every locator and original hash survives."""
        if not self.path.exists():
            return {'converted': 0, 'can_continue': False}
        conn = sqlite3.connect(self.path.as_uri()+'?mode=ro', uri=True)
        try:
            has_cas = conn.execute("SELECT 1 FROM sqlite_master WHERE name='cas_records'").fetchone()
            clause = ('WHERE NOT EXISTS(SELECT 1 FROM cas_records c WHERE c.kind=r.kind '
                      'AND c.record_key=r.record_key AND c.revision=r.revision)') if has_cas else ''
            if conn.execute("SELECT 1 FROM sqlite_master WHERE name='packed_records'").fetchone():
                clause += (' AND ' if clause else 'WHERE ') + ('NOT EXISTS(SELECT 1 FROM packed_records p '
                    'WHERE p.kind=r.kind AND p.record_key=r.record_key AND p.revision=r.revision)')
            selected = conn.execute('SELECT kind,record_key,revision FROM records r '+clause+
                " ORDER BY (r.kind='round') DESC,(r.kind='research_memory') DESC,r.rowid LIMIT ?",
                                    (max(1, limit),)).fetchall()
        finally:
            conn.close()
        deadline = time.monotonic()+budget_seconds
        converted = 0
        for kind, key, revision in selected:
            if time.monotonic() >= deadline:
                break
            locator = {'archive_path': str(self.path), 'kind': kind, 'key': key, 'revision': revision}
            value = self.read(locator)
            self._put(kind, key, value, rewrite_legacy=True)
            converted += 1
        return {'converted': converted, 'can_continue': converted<len(selected) or len(selected)==limit}

    def build_dense_copy(self, target_path):
        """Build and verify a dense generation; caller excludes archive writers.

        Record rowids survive so FTS references and version ordering stay valid.
        Large compressed blobs use rowid pages rather than small-key B-tree pages.
        The source file is never modified, and no VACUUM runs on the live DB.
        """
        target_path = Path(target_path).resolve()
        if target_path.exists():
            raise FileExistsError(target_path)
        source = sqlite3.connect(self.path.as_uri()+'?mode=ro', uri=True)
        target = sqlite3.connect(target_path)
        success = False
        try:
            source.execute('BEGIN')
            schema = {name: sql for name, sql in source.execute(
                "SELECT name,sql FROM sqlite_master WHERE type='table'")}
            owned = {'records','archive_blobs','cas_records','memory_index','document_search',
                     'packed_records','packed_blocks'}
            if any(name not in owned and not name.startswith(('sqlite_', 'document_search_')) for name in schema):
                raise RuntimeError('Unknown archive table; dense replacement refused')
            target.execute('PRAGMA auto_vacuum=INCREMENTAL')
            target.execute('PRAGMA synchronous=FULL')
            target.execute(f'PRAGMA max_page_count={max(1,self.max_bytes//4096)}')
            for name in ('records','archive_blobs','cas_records','memory_index','packed_blocks','packed_records'):
                if name not in schema:
                    continue
                sql = schema[name]
                if name == 'archive_blobs':
                    sql = re.sub(r'\s+WITHOUT\s+ROWID\s*$', '', sql, flags=re.I)
                target.execute(sql)
            target.execute("CREATE VIRTUAL TABLE document_search USING fts5(content,content='',tokenize='trigram')")
            target.execute('BEGIN IMMEDIATE')
            for name in ('records','archive_blobs','cas_records','memory_index','packed_blocks','packed_records'):
                if name not in schema:
                    continue
                fields = [r[1] for r in source.execute(f'PRAGMA table_info("{name}")')]
                if name == 'records':
                    fields.insert(0, 'rowid')
                columns = ','.join('"'+field+'"' for field in fields)
                target.executemany(f'INSERT INTO "{name}"({columns}) VALUES ({",".join("?" for _ in fields)})',
                                   source.execute(f'SELECT {columns} FROM "{name}"'))
            block_cache = {}
            for kind,key,revision,rowid in target.execute('SELECT kind,record_key,revision,rowid FROM records'):
                value = self._read_record(target,kind,key,revision,block_cache=block_cache)
                if kind == 'document':
                    target.execute('INSERT INTO document_search(rowid,content) VALUES (?,?)',
                                   (rowid, str(value.get('content') or '')))
            for (sql,) in source.execute("SELECT sql FROM sqlite_master WHERE type='index' AND sql IS NOT NULL"):
                target.execute(sql)
            target.commit()
            if target.execute('PRAGMA quick_check').fetchone()[0] != 'ok':
                raise RuntimeError('Dense archive integrity check failed')
            success = True
            return {'before_bytes': self.path.stat().st_size, 'after_bytes': target_path.stat().st_size,
                    'records_verified': target.execute('SELECT count(*) FROM records').fetchone()[0]}
        finally:
            source.close(); target.close()
            if not success:
                target_path.unlink(missing_ok=True)

    def _connect_rw(self):
        conn = sqlite3.connect(self.path, timeout=5)
        conn.execute('PRAGMA synchronous=FULL')
        return conn

    def backfill_refs(self, *, budget_seconds=1.0, batch=500) -> dict:
        """Resumable one-time refcount build for an existing archive."""
        report = {'records_counted': 0, 'complete': False}
        # A fresh archive starts fully counted (boundary 0), so put maintains it.
        self.path.parent.mkdir(parents=True, exist_ok=True)
        deadline = time.monotonic() + budget_seconds
        with archive_write_lock(self.path):
            conn = self._connect_rw()
            try:
                _ensure_forget_schema(conn)
                conn.commit()
                meta = _meta(conn)
                if 'refs_boundary' not in meta:
                    boundary = conn.execute('SELECT COALESCE(max(rowid),0) FROM records').fetchone()[0] \
                        if _has_table(conn, 'records') else 0
                    conn.executemany('INSERT OR REPLACE INTO archive_meta VALUES (?,?)',
                                     [('refs_boundary', str(boundary)), ('refs_cursor', '0'),
                                      ('refs_complete', '0')])
                    conn.commit()
                    meta = _meta(conn)
                if meta.get('refs_complete') == '1':
                    report['complete'] = True
                    return report
                boundary, cursor = int(meta['refs_boundary']), int(meta['refs_cursor'])
                while True:
                    rows = conn.execute(
                        'SELECT r.rowid,c.root_hash,c.format FROM records r JOIN cas_records c '
                        'ON c.kind=r.kind AND c.record_key=r.record_key AND c.revision=r.revision '
                        'WHERE r.rowid>? AND r.rowid<=? ORDER BY r.rowid LIMIT ?',
                        (cursor, boundary, batch)).fetchall() if boundary else []
                    conn.execute('BEGIN IMMEDIATE')
                    if not rows:
                        conn.execute("INSERT OR REPLACE INTO archive_meta VALUES ('refs_complete','1')")
                        conn.execute("INSERT OR REPLACE INTO archive_meta VALUES ('refs_cursor',?)",
                                     (str(boundary),))
                        conn.commit()
                        report['complete'] = True
                        break
                    counts = {}
                    for _rowid, root, fmt in rows:
                        for digest in _record_digests(conn, root, fmt):
                            counts[digest] = counts.get(digest, 0) + 1
                    conn.executemany('INSERT INTO blob_refs VALUES (?,?) ON CONFLICT(digest) '
                                     'DO UPDATE SET refs=refs+excluded.refs', list(counts.items()))
                    cursor = rows[-1][0]
                    conn.execute("INSERT OR REPLACE INTO archive_meta VALUES ('refs_cursor',?)", (str(cursor),))
                    conn.commit()
                    report['records_counted'] += len(rows)
                    if time.monotonic() >= deadline:
                        break
                report['cursor'], report['boundary'] = cursor, boundary
                return report
            except BaseException:
                if conn.in_transaction:
                    conn.rollback()
                raise
            finally:
                conn.close()

    def refs_complete(self) -> bool:
        if not self.path.exists():
            return False
        conn = sqlite3.connect(self.path.resolve().as_uri() + '?mode=ro', uri=True)
        try:
            return _meta(conn).get('refs_complete') == '1'
        finally:
            conn.close()

    def forget(self, items, *, reason: str, replaced_by: dict | None = None, guard=None) -> dict:
        """Delete records, leaving tombstones; blobs are released by refcount.

        ``items`` are (kind, key, revision). ``payload_member`` items only write
        a tombstone (the member itself leaves when its batch is compacted).
        ``guard(conn, items) -> items`` runs under the write lock inside the
        deleting transaction, so it can re-verify candidates against live
        state that no other archive writer can change before the commit.
        """
        report = {'forgotten': 0, 'raw_bytes': 0, 'missing': 0, 'guarded': 0}
        if not self.path.exists():
            return report
        replaced = json.dumps(replaced_by, sort_keys=True) if replaced_by else None
        with archive_write_lock(self.path):
            conn = self._connect_rw()
            try:
                _ensure_forget_schema(conn)
                conn.commit()
                packed = _has_table(conn, 'packed_records')
                conn.execute('BEGIN IMMEDIATE')
                if guard is not None:
                    items = list(items)
                    kept = list(guard(conn, items))
                    report['guarded'] = len(items) - len(kept)
                    items = kept
                meta = _meta(conn)
                now = _utc_now()
                for kind, key, revision in items:
                    if kind == 'payload_member':
                        conn.execute('INSERT OR REPLACE INTO archive_tombstones VALUES (?,?,?,?,?,?,?)',
                                     (kind, key, revision, reason, None, None, now))
                        report['forgotten'] += 1
                        continue
                    row = conn.execute('SELECT rowid,raw_bytes FROM records WHERE kind=? AND record_key=? '
                                       'AND revision=?', (kind, key, revision)).fetchone()
                    if row is None:
                        report['missing'] += 1
                        continue
                    rowid, raw_bytes = row
                    if kind == 'document':
                        # Contentless FTS5 deletes need the original indexed text.
                        value = self._read_record(conn, kind, key, revision)
                        conn.execute("INSERT INTO document_search(document_search,rowid,content) "
                                     "VALUES ('delete',?,?)", (rowid, str(value.get('content') or '')))
                    cas = conn.execute('SELECT root_hash,format FROM cas_records WHERE kind=? AND record_key=? '
                                       'AND revision=?', (kind, key, revision)).fetchone()
                    if cas and _refs_counted(meta, rowid):
                        conn.executemany('UPDATE blob_refs SET refs=refs-1 WHERE digest=?',
                                         [(d,) for d in _record_digests(conn, cas[0], cas[1])])
                    for table in ('records', 'cas_records', 'memory_index') + (('packed_records',) if packed else ()):
                        conn.execute(f'DELETE FROM {table} WHERE kind=? AND record_key=? AND revision=?',
                                     (kind, key, revision))
                    conn.execute('INSERT OR REPLACE INTO archive_tombstones VALUES (?,?,?,?,?,?,?)',
                                 (kind, key, revision, reason, replaced, raw_bytes, now))
                    report['forgotten'] += 1
                    report['raw_bytes'] += raw_bytes
                conn.commit()
                return report
            except BaseException:
                if conn.in_transaction:
                    conn.rollback()
                raise
            finally:
                conn.close()

    def sweep(self, *, budget_seconds=1.0, batch=2000, vacuum_pages=4096) -> dict:
        """Release unreferenced blobs once refcounts are complete; then shrink."""
        report = {'blobs_deleted': 0, 'blob_bytes': 0, 'pages_vacuumed': 0, 'ready': False}
        if not self.path.exists():
            return report
        deadline = time.monotonic() + budget_seconds
        with archive_write_lock(self.path):
            conn = self._connect_rw()
            try:
                meta = _meta(conn)
                if meta.get('refs_complete') != '1' or _has_table(conn, 'packed_records'):
                    return report
                report['ready'] = True
                if not _has_table(conn, 'archive_blobs'):
                    return report
                orphan_done = meta.get('orphan_sweep') == '1'
                while True:
                    conn.execute('BEGIN IMMEDIATE')
                    digests = [r[0] for r in conn.execute(
                        'SELECT digest FROM blob_refs WHERE refs<=0 LIMIT ?', (batch,))]
                    if not digests and not orphan_done:
                        # Blobs that no counted record reaches (e.g. left by old migrations).
                        digests = [r[0] for r in conn.execute(
                            'SELECT b.digest FROM archive_blobs b WHERE NOT EXISTS('
                            'SELECT 1 FROM blob_refs r WHERE r.digest=b.digest) LIMIT ?', (batch,))]
                        if not digests:
                            conn.execute("INSERT OR REPLACE INTO archive_meta VALUES ('orphan_sweep','1')")
                            orphan_done = True
                    if not digests:
                        conn.commit()
                        break
                    marks = ','.join('?' for _ in digests)
                    report['blob_bytes'] += conn.execute(
                        f'SELECT COALESCE(sum(length(payload)),0) FROM archive_blobs WHERE digest IN ({marks})',
                        digests).fetchone()[0]
                    conn.execute(f'DELETE FROM archive_blobs WHERE digest IN ({marks})', digests)
                    conn.execute(f'DELETE FROM blob_refs WHERE digest IN ({marks})', digests)
                    conn.commit()
                    report['blobs_deleted'] += len(digests)
                    if time.monotonic() >= deadline:
                        break
                if vacuum_pages and conn.execute('PRAGMA auto_vacuum').fetchone()[0] == 2:
                    before = conn.execute('PRAGMA freelist_count').fetchone()[0]
                    conn.execute(f'PRAGMA incremental_vacuum({int(vacuum_pages)})').fetchall()
                    report['pages_vacuumed'] = before - conn.execute('PRAGMA freelist_count').fetchone()[0]
                return report
            except BaseException:
                if conn.in_transaction:
                    conn.rollback()
                raise
            finally:
                conn.close()

    def referenced_revisions(self, kinds=('research_memory', 'memory_unit'), *,
                             cache: dict | None = None, conn=None) -> set:
        """Revisions named by locators nested inside archived records.

        Records are immutable per revision, so ``cache`` (a dict owned by the
        caller) memoizes each record's references: repeat calls only decode
        records added since, yet always reflect the records live right now.
        ``conn`` lets a caller check inside its own write transaction.
        """
        found = set()
        own = conn is None
        if own:
            if not self.path.exists():
                return found
            conn = sqlite3.connect(self.path.resolve().as_uri() + '?mode=ro', uri=True)
        try:
            if own:
                conn.execute('BEGIN')
            if not _has_table(conn, 'cas_records'):
                return found
            marks = ','.join('?' for _ in kinds)
            seen = set()
            for ident in conn.execute(f'SELECT kind,record_key,revision,root_hash FROM cas_records '
                                      f'WHERE kind IN ({marks})', tuple(kinds)).fetchall():
                refs = cache.get(ident) if cache is not None else None
                if refs is None:
                    refs = frozenset(m.decode() for m in _REVISION_RE.findall(_load_blob(conn, ident[3])))
                    if cache is not None:
                        cache[ident] = refs
                seen.add(ident)
                found |= refs
            if cache is not None:
                for ident in [i for i in cache if i not in seen]:
                    del cache[ident]
            return found
        finally:
            if own:
                conn.close()

    @staticmethod
    def has_newer_revision(conn, kind: str, key: str, revision: str) -> bool:
        """True while a later revision of the same record is still live."""
        row = conn.execute('SELECT rowid FROM records WHERE kind=? AND record_key=? AND revision=?',
                           (kind, key, revision)).fetchone()
        return row is not None and conn.execute(
            'SELECT 1 FROM records WHERE kind=? AND record_key=? AND rowid>? LIMIT 1',
            (kind, key, row[0])).fetchone() is not None

    def superseded_candidates(self, protected: set, *, keep_per_day=1,
                              kinds=('memory_unit', 'round'), limit=2000) -> list:
        """Old revisions needed neither for latest nor point-in-time (per day) reads."""
        if not self.path.exists():
            return []
        kinds = tuple(kinds)
        conn = sqlite3.connect(self.path.resolve().as_uri() + '?mode=ro', uri=True)
        try:
            marks = ','.join('?' for _ in kinds)
            rows = conn.execute(
                'SELECT r.rowid,r.kind,r.record_key,r.revision,i.available_at FROM records r '
                'LEFT JOIN memory_index i ON i.kind=r.kind AND i.record_key=r.record_key AND i.revision=r.revision '
                f'WHERE r.kind IN ({marks}) AND (r.kind,r.record_key) IN ('
                f'SELECT kind,record_key FROM records WHERE kind IN ({marks}) '
                'GROUP BY kind,record_key HAVING count(*)>1)', kinds + kinds).fetchall()
        finally:
            conn.close()
        groups = {}
        for row in rows:
            groups.setdefault((row[1], row[2]), []).append(row)
        out = []
        for (kind, key), revs in sorted(groups.items()):
            revs.sort(key=lambda r: r[0], reverse=True)
            kept_days = {}
            for index, (_rowid, _kind, _key, revision, available_at) in enumerate(revs):
                day = (available_at or '')[:10]
                if index == 0 or revision in protected:
                    kept_days[day] = kept_days.get(day, 0) + 1
                    continue
                # Point-in-time reads keep the latest revision of each day.
                if keep_per_day > 0 and day and kept_days.get(day, 0) < keep_per_day:
                    kept_days[day] = kept_days.get(day, 0) + 1
                    continue
                out.append((kind, key, revision))
                if len(out) >= limit:
                    return out
        return out

    def revisions(self, kind: str, key: str) -> list:
        """All live revisions of one record, oldest first."""
        if not self.path.exists():
            return []
        conn = sqlite3.connect(self.path.resolve().as_uri() + '?mode=ro', uri=True)
        try:
            if not _has_table(conn, 'records'):
                return []
            return [r[0] for r in conn.execute(
                'SELECT revision FROM records WHERE kind=? AND record_key=? ORDER BY rowid', (kind, key))]
        finally:
            conn.close()

    def tombstoned(self, items) -> set:
        """Subset of (kind, key, revision) items that carry a tombstone."""
        items = list(items)
        if not items or not self.path.exists():
            return set()
        conn = sqlite3.connect(self.path.resolve().as_uri() + '?mode=ro', uri=True)
        try:
            if not _has_table(conn, 'archive_tombstones'):
                return set()
            return {tuple(item) for item in items if conn.execute(
                'SELECT 1 FROM archive_tombstones WHERE kind=? AND record_key=? AND revision=?',
                tuple(item)).fetchone()}
        finally:
            conn.close()

    def usage(self) -> dict:
        """Live bytes (file minus reusable free pages) against the fixed budget."""
        if not self.path.exists():
            return {'used_bytes': 0, 'max_bytes': self.max_bytes, 'ratio': 0.0, 'free_bytes': 0}
        conn = sqlite3.connect(self.path.resolve().as_uri() + '?mode=ro', uri=True, timeout=1)
        try:
            page_size = conn.execute('PRAGMA page_size').fetchone()[0]
            free = conn.execute('PRAGMA freelist_count').fetchone()[0] * page_size
        finally:
            conn.close()
        used = max(0, self.path.stat().st_size - free)
        return {'used_bytes': used, 'max_bytes': self.max_bytes,
                'ratio': used / max(1, self.max_bytes), 'free_bytes': free}

    def latest_locator(self, kind: str, key: str) -> dict | None:
        if not self.path.exists():
            return None
        conn = sqlite3.connect(self.path.as_uri() + "?mode=ro", uri=True)
        try:
            row = conn.execute(
                "SELECT revision FROM records WHERE kind=? AND record_key=? ORDER BY rowid DESC LIMIT 1",
                (kind, key),
            ).fetchone()
            return {"archive_path": str(self.path), "kind": kind, "key": key,
                    "revision": row[0]} if row else None
        finally:
            conn.close()


async def ensure_storage_schema(conn):
    # execute individually: executescript would commit a caller's transaction.
    statements = [
        """CREATE TABLE IF NOT EXISTS archived_payloads(
            kind TEXT NOT NULL, record_id TEXT NOT NULL, locator_json TEXT NOT NULL,
            hot_evicted INTEGER NOT NULL DEFAULT 0,
            PRIMARY KEY(kind,record_id))""",
        """CREATE TABLE IF NOT EXISTS storage_jobs(
            kind TEXT NOT NULL, record_id TEXT NOT NULL, policy_version TEXT NOT NULL,
            state TEXT NOT NULL, manifest_hash TEXT, locator_json TEXT,
            updated_at TEXT NOT NULL, error TEXT,
            PRIMARY KEY(kind,record_id,policy_version))""",
        """CREATE TABLE IF NOT EXISTS research_memories(
            round_id TEXT NOT NULL, source_hash TEXT NOT NULL, topic TEXT NOT NULL,
            available_at TEXT NOT NULL, completed_at TEXT NOT NULL,
            status TEXT NOT NULL, memory_json TEXT NOT NULL,
            PRIMARY KEY(round_id,source_hash))""",
        """CREATE INDEX IF NOT EXISTS idx_research_memories_topic
            ON research_memories(topic,available_at DESC)""",
        """CREATE TABLE IF NOT EXISTS storage_pins(
            kind TEXT NOT NULL, record_id TEXT NOT NULL, reason TEXT NOT NULL,
            PRIMARY KEY(kind,record_id))""",
    ]
    for sql in statements:
        await conn.execute(sql)
    from .bounded_memory import ensure_memory_schema
    await ensure_memory_schema(conn)


async def hydrate_payload(conn, kind: str, row: dict, field: str) -> dict:
    import asyncio
    if row.get(field):
        return row
    async with conn.execute(
        "SELECT locator_json FROM archived_payloads "
        "WHERE kind=? AND record_id=? AND hot_evicted=1", (kind, str(row["id"])),
    ) as cursor:
        archived = await cursor.fetchone()
    if archived:
        try:
            original = await asyncio.to_thread(ArchiveStore.read, json.loads(archived[0]))
        except ArchiveForgotten:
            # Distilled away by metabolism: the hot skeleton stays authoritative.
            return row
        row[field] = original.get(field)
        if kind == "document":
            row["embedding"] = original.get("embedding")
    return row


async def search_cold_documents(conn, query: str, *, sector=None, limit=100) -> list[dict]:
    """Search archived bodies while accepting only the currently active revision."""
    import asyncio
    async with conn.execute(
        "SELECT DISTINCT json_extract(locator_json,'$.archive_path') FROM archived_payloads "
        "WHERE kind='document' AND hot_evicted=1"
    ) as cursor:
        paths = [r[0] for r in await cursor.fetchall()]
    found = []
    for path in paths:
        matches = await asyncio.to_thread(ArchiveStore(path).find_documents, query)
        for start in range(0, len(matches), 300):
            batch = matches[start:start+300]
            sql = "WITH matches(id,revision) AS (VALUES " + ",".join("(?,?)" for _ in batch) + ") "
            sql += """SELECT d.* FROM matches m JOIN documents d ON d.id=m.id
                JOIN archived_payloads a ON a.kind='document' AND a.record_id=d.id
                WHERE d.content IS NULL AND a.hot_evicted=1
                AND json_extract(a.locator_json,'$.revision')=m.revision
                AND json_extract(a.locator_json,'$.archive_path')=?
                AND COALESCE(d.source,'')<>'obsidian_wiki'"""
            params = [value for pair in batch for value in pair] + [path]
            if sector:
                sql += " AND d.sector=?"
                params.append(sector)
            sql += " ORDER BY d.created_at DESC LIMIT ?"
            params.append(max(0, limit))
            async with conn.execute(sql, params) as cursor:
                found.extend(dict(r) for r in await cursor.fetchall())
    return sorted(found, key=lambda r: str(r.get("created_at") or ""), reverse=True)[:max(0, limit)]


def consistent_backup(source_path: Path, target_path: Path) -> None:
    target_path.parent.mkdir(parents=True, exist_ok=True)
    if target_path.exists():
        raise FileExistsError(target_path)
    source = sqlite3.connect(source_path.resolve().as_uri() + "?mode=ro", uri=True)
    target = sqlite3.connect(target_path)
    try:
        source.backup(target)
        if target.execute("PRAGMA quick_check").fetchone()[0] != "ok":
            raise RuntimeError("Backup integrity check failed")
    finally:
        target.close()
        source.close()
