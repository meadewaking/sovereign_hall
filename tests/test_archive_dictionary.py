from contextlib import closing
import hashlib
import random
import sqlite3
import zlib

import pytest

from sovereign_hall.services.archive_dictionary import PREFIX, recompress_archive
from sovereign_hall.services.storage_archive import ArchiveStore, _record_digests, archive_write_lock, content_hash


def archive_with_shared_text(path):
    store = ArchiveStore(path)
    store.backfill_refs()
    common = random.Random(4).randbytes(320).hex()
    rows = [{'id': i, 'raw_output': f'原文 {i}: {common}'} for i in range(150)]
    source = store.put('round', 'closed', {'committee_turns': rows})
    members = {f'committee_turn:{r["id"]}': r for r in rows}
    batch = store.put('payload_batch', 'test', {'members': members})
    return store, rows, source, batch


def test_encoded_cas_keeps_roots_members_and_lifecycle(tmp_path):
    store, rows, src, batch = archive_with_shared_text(tmp_path/'cold.db')
    with archive_write_lock(store.path):
        assert recompress_archive(store)['status'] == 'writer_busy'
    first = recompress_archive(store, max_batches=1)
    assert first['converted'] and first['can_continue']
    assert not recompress_archive(store)['can_continue']
    assert recompress_archive(store)['scanned'] == 0
    assert store.read(src) == {'committee_turns': rows}
    loc = {**batch, 'member': 'committee_turn:37', 'member_hash': content_hash(rows[37])}
    assert store.read(loc) == rows[37]
    assert store.put('round', 'closed', {'committee_turns': rows})['packed_bytes'] == 0
    with closing(sqlite3.connect(store.path)) as conn:
        for root,fmt in conn.execute('SELECT root_hash,format FROM cas_records'):
            assert root in _record_digests(conn,root,fmt)
    store.forget([('round',src['key'],src['revision'])], reason='test')
    store.sweep()
    assert store.read(loc) == rows[37]
    new = store.put('memo','after',{'id':5,'正文':'以后'})
    assert store.read(new) == {'id':5,'正文':'以后'}


def test_encoding_and_resume_cursor_roll_back_together(tmp_path):
    store, rows, source, _ = archive_with_shared_text(tmp_path/'cold.db')
    with closing(sqlite3.connect(store.path)) as conn:
        conn.execute("CREATE TRIGGER interrupt BEFORE INSERT ON archive_meta WHEN new.key='dictionary_blob_cursor_v1' BEGIN SELECT RAISE(ABORT,'interrupted'); END")
    with pytest.raises(sqlite3.IntegrityError, match='interrupted'):
        recompress_archive(store)
    with closing(sqlite3.connect(store.path)) as conn:
        assert not conn.execute('SELECT 1 FROM archive_blobs WHERE substr(payload,1,4)=?',(PREFIX,)).fetchone()
        conn.execute('DROP TRIGGER interrupt')
    assert store.read(source) == {'committee_turns': rows}
    assert recompress_archive(store)['converted']
    with closing(sqlite3.connect(store.path)) as conn:
        conn.execute('UPDATE archive_dictionary SET payload=? WHERE id=1',(b'bad',));conn.commit()
    with pytest.raises(RuntimeError, match='corrupt archive dictionary'):
        store.read(source)


def test_bad_source_is_retained_and_oversized_member_is_skipped(tmp_path):
    store, _, _, _ = archive_with_shared_text(tmp_path/'cold.db')
    original = b'x' * (2*1024**2+1)
    with closing(sqlite3.connect(store.path)) as conn:
        conn.execute('INSERT INTO archive_blobs VALUES(?,?,?)', (hashlib.sha256(original).hexdigest(), zlib.compress(original), len(original)))
        conn.execute("UPDATE archive_blobs SET raw_bytes=raw_bytes+1 WHERE rowid=4");conn.commit()
    with pytest.raises(RuntimeError, match='Source blob checksum'):
        recompress_archive(store)
    with closing(sqlite3.connect(store.path)) as conn:
        assert not conn.execute("SELECT 1 FROM archive_meta WHERE key='dictionary_blob_cursor_v1'").fetchone()
        conn.execute('UPDATE archive_blobs SET raw_bytes=raw_bytes-1 WHERE rowid=4');conn.commit()
    recompress_archive(store)
    with closing(sqlite3.connect(store.path)) as conn:
        assert conn.execute('SELECT payload FROM archive_blobs WHERE digest=?',(hashlib.sha256(original).hexdigest(),)).fetchone()[0] == zlib.compress(original)
