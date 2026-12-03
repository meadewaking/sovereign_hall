import asyncio
import threading

import pytest

from sovereign_hall.services.vector_db import VectorDatabase


async def test_startup_scan_yields_and_cancellation_joins_owned_worker(tmp_path, monkeypatch):
    wiki = VectorDatabase(wiki_root=str(tmp_path))
    scanning, release = threading.Event(), threading.Event()

    def refresh():
        scanning.set()
        assert release.wait(3)

    monkeypatch.setattr(wiki.knowledge, '_refresh_documents', refresh)
    task = asyncio.create_task(wiki.initialize())
    try:
        assert await asyncio.to_thread(scanning.wait, 1)
        task.cancel()
        await asyncio.sleep(0)
        assert not task.done()
    finally:
        release.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert not wiki._index_ready
