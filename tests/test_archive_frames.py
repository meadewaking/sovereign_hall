from contextlib import closing
import random
import sqlite3

import pytest

from sovereign_hall.services.archive_dictionary import recompress_archive
from sovereign_hall.services.archive_frames import PREFIX, pack_archive_frames
from sovereign_hall.services.storage_archive import ArchiveStore, _load_blob, archive_write_lock


def archive(path):
    store = ArchiveStore(path)
    store.backfill_refs()
    # Adjacent values share an arbitrary byte sequence, even across keys and revisions.
    text = random.Random(2026).randbytes(1024).hex()
    values = [{'content': f'原文 {i}: {text}'} for i in range(160)]
    locators = [store.put('memo', str(i), value) for i, value in enumerate(values)]
    return store, values, locators


def test_shared_frame_resumes_with_existing_locators_and_sweep(tmp_path):
    store, values, loc = archive(tmp_path/'cold.db')
    with archive_write_lock(store.path):
        assert pack_archive_frames(store)['status'] == 'writer_busy'
    first = pack_archive_frames(store, max_frames=1)
    assert first['converted'] and first['can_continue']
    second = pack_archive_frames(ArchiveStore(store.path), budget_seconds=5)
    assert second['converted'] and not second['can_continue']
    assert pack_archive_frames(store)['converted'] == 0
    assert [store.read(item) for item in loc] == values
    assert store.put('memo', '0', values[0])['packed_bytes'] == 0
    # Another maintenance strategy can run after the physical conversion, and
    # an old-style writer can add an independent record without touching frames.
    late = store.put('memo', 'new', {'key': '今晨', 'value': 'daily'*200})
    recompress_archive(store)
    assert store.read(late)['key'] == '今晨'
    store.forget([('memo', item['key'], item['revision']) for item in loc[1:]], reason='test')
    store.sweep(budget_seconds=5)
    assert store.read(loc[0]) == values[0]
    with closing(sqlite3.connect(store.path)) as db:
        assert db.execute('SELECT members FROM archive_frames').fetchall() == [(1,)]
    store.forget([('memo', loc[0]['key'], loc[0]['revision'])], reason='test')
    store.sweep()
    with closing(sqlite3.connect(store.path)) as db:
        assert db.execute('SELECT count(*) FROM archive_frames').fetchone()[0] == 0
    assert store.read(late)['key'] == '今晨'


def test_future_daily_dictionary_pass_can_read_a_mixed_archive(tmp_path):
    store, values, loc = archive(tmp_path/'cold.db')
    recompress_archive(store, budget_seconds=5)
    assert pack_archive_frames(store, budget_seconds=5)['converted']
    assert [store.read(item) for item in loc] == values
    new = store.put('memo', 'today', {'evidence': values[0]['content']})
    recompress_archive(store)
    assert store.read(new) == {'evidence': values[0]['content']}


@pytest.mark.parametrize('stop', ['cursor', 'readback'])
def test_transaction_preserves_data_and_cursor_on_failure(tmp_path, stop):
    store, values, loc = archive(tmp_path/'cold.db')
    with closing(sqlite3.connect(store.path)) as db:
        if stop == 'cursor':
            db.execute("""CREATE TRIGGER stop BEFORE INSERT ON archive_meta WHEN NEW.key='framed_blob_cursor_v1'
                          BEGIN SELECT RAISE(ABORT, 'stop'); END""")
        else:
            from sovereign_hall.services.archive_frames import _ensure_schema
            _ensure_schema(db)
            db.execute("""CREATE TRIGGER stop AFTER INSERT ON archive_frames BEGIN
                          UPDATE archive_frames SET sha256=zeroblob(32) WHERE id=NEW.id; END""")
    with pytest.raises((sqlite3.IntegrityError, RuntimeError)):
        pack_archive_frames(store)
    with closing(sqlite3.connect(store.path)) as db:
        assert not db.execute('SELECT 1 FROM archive_blobs WHERE substr(payload,1,4)=?', (PREFIX,)).fetchone()
        assert not db.execute("SELECT 1 FROM archive_meta WHERE key='framed_blob_cursor_v1'").fetchone()
        db.execute('DROP TRIGGER stop')
    assert [store.read(item) for item in loc] == values
    assert pack_archive_frames(store)['converted']
    with closing(sqlite3.connect(store.path)) as db:
        first = loc[0]['revision']
        with db:
            db.execute('UPDATE archive_frames SET sha256=zeroblob(32) WHERE id=(SELECT min(id) FROM archive_frames)')
        with pytest.raises(RuntimeError, match='checksum'):
            _load_blob(db, first)
