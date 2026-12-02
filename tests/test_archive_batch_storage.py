import random
import sqlite3
from collections import Counter
from contextlib import closing

import pytest

from sovereign_hall.services.archive_batch_storage import share_archived_batch_members
from sovereign_hall.services.storage_archive import (
    ArchiveStore, _record_digests, archive_write_lock, canonical_bytes, content_hash,
)


def batch(store, seed):
    turn = {'id': seed, 'raw_output': random.Random(seed).randbytes(48_000), 'name': '原文'}
    solo = {'id': seed + 1, 'raw_output': 'unshared'}
    source = store.put('committee_turn', str(seed), turn)
    members = {f'committee_turn:{seed}': turn, f'research_diagnostic:{seed}': turn,
               f'committee_turn:{seed + 1}': solo}
    loc = store.put('payload_batch', content_hash(members), {'members': members})
    return source, loc, members


def check_refs(store):
    with closing(sqlite3.connect(store.path)) as conn:
        expected = Counter()
        for root, fmt in conn.execute('SELECT root_hash,format FROM cas_records'):
            expected.update(_record_digests(conn, root, fmt))
        assert dict(expected) == dict(conn.execute('SELECT digest,refs FROM blob_refs'))
        assert set(expected) == {r[0] for r in conn.execute('SELECT digest FROM archive_blobs')}


def test_bounded_conversion_resumes_and_reuses_exact_shared_bytes(tmp_path):
    store = ArchiveStore(tmp_path / 'cold.db')
    records = [batch(store, n) for n in (1, 3)]
    store.backfill_refs(budget_seconds=5)
    before = store.usage()['used_bytes']
    store.max_bytes = store.path.stat().st_size  # no temporary extra page allowance
    first = share_archived_batch_members(store, limit=1)
    assert first['converted'] == 1 and first['can_continue']
    resumed = ArchiveStore(store.path, store.max_bytes)
    second = share_archived_batch_members(resumed, limit=1)
    assert second['converted'] == 1 and not second['can_continue']
    assert share_archived_batch_members(resumed)['scanned'] == 0
    check_refs(resumed)
    assert resumed.usage()['used_bytes'] < before
    assert resumed.path.stat().st_size <= resumed.max_bytes
    for source, loc, members in records:
        assert canonical_bytes(store.read(loc)) == canonical_bytes({'members': members})
        assert store.put('payload_batch', loc['key'], {'members': members})['packed_bytes'] == 0
        for name, member in members.items():
            assert store.read({**loc, 'member': name, 'member_hash': content_hash(member)}) == member
        # Losing the other reference later does not strand the existing locator.
        store.forget([('committee_turn',source['key'],source['revision'])], reason='test')
        store.sweep()
        assert store.read(loc) == {'members': members}
        store.forget([('payload_batch',loc['key'],loc['revision'])], reason='test')
        store.sweep()
        check_refs(store)


@pytest.mark.parametrize('failure', ['write','readback'])
def test_failed_conversion_rolls_back_original_root_refs_and_cursor(tmp_path, failure):
    store = ArchiveStore(tmp_path / 'cold.db')
    source, loc, members = batch(store, 10)
    store.backfill_refs()
    with closing(sqlite3.connect(store.path)) as conn:
        if failure == 'write':
            conn.execute("CREATE TRIGGER stop BEFORE UPDATE ON cas_records BEGIN SELECT RAISE(ABORT,'stop'); END")
        else:
            # A corrupt shared copy must never replace the good inline copy.
            conn.execute('UPDATE archive_blobs SET payload=? WHERE digest=?', (b'corrupt',source['revision']))
        conn.commit()
        before = conn.execute('SELECT * FROM blob_refs ORDER BY digest').fetchall()
    import zlib
    with pytest.raises((sqlite3.IntegrityError, zlib.error)):
        share_archived_batch_members(store)
    assert store.read(loc) == {'members': members}
    with closing(sqlite3.connect(store.path)) as conn:
        assert conn.execute('SELECT * FROM blob_refs ORDER BY digest').fetchall() == before
        assert not conn.execute("SELECT 1 FROM archive_meta WHERE key='shared_batch_rowid_v1'").fetchone()
        assert conn.execute('SELECT count(*) FROM cas_records WHERE format=4').fetchone()[0] == 0


def test_busy_unshared_partial_counts_and_shared_root_remain_readable(tmp_path):
    store = ArchiveStore(tmp_path / 'cold.db')
    _, loc, members = batch(store, 1)
    store.put('note', 'another-root', {'members': members})  # same flat root
    other = store.put('payload_batch','unique', {'members':{'x': {'id': 3,'raw_output': 'only here'}}})
    assert share_archived_batch_members(store)['scanned'] == 0
    store.backfill_refs()
    with archive_write_lock(store.path):
        assert share_archived_batch_members(store)['status'] == 'writer_busy'
    assert share_archived_batch_members(store)['converted'] == 0
    assert store.read(other)['members']['x']['raw_output'] == 'only here'
    assert store.read(loc) == {'members': members}
    check_refs(store)


def test_writer_shares_new_batches_and_skips_unique_ones(tmp_path):
    store = ArchiveStore(tmp_path / 'cold.db')
    store.backfill_refs()
    _, loc, members = batch(store, 7)
    other = store.put('payload_batch', 'separate', {'members': {'x': {'id': 4}}})
    with closing(sqlite3.connect(store.path)) as conn:
        formats = dict(conn.execute("SELECT record_key,format FROM cas_records WHERE kind='payload_batch'"))
    assert formats == {loc['key']: 4, other['key']: 1}
    assert store.read(loc) == {'members': members}
    assert store.put('payload_batch', loc['key'], {'members': members})['packed_bytes'] == 0
    check_refs(store)
