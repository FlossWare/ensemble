"""Regression tests for the stdlib fast path in SqliteQueueStore.enqueue.

Review findings (2026-11-29):
1. In-memory engine URLs must NOT take the fast path — sqlite3.connect()
   would open a private empty database and fail (or worse, create a
   stray file for file: URI forms).
2. attach_engine() must recompute the fast-path target — a stale file
   path would write items no consumer attached to the new engine sees.
"""
import asyncio
import sqlite3

from ensemble.queue_store import SqliteQueueStore


def test_in_memory_engine_takes_sqlalchemy_path(tmp_path):
    store = SqliteQueueStore(f"sqlite+aiosqlite:///:memory:")
    assert store._sqlite_path is None

    async def exercise():
        await store.initialize()
        enqueued = await store.enqueue(
            [{"path": "/tmp/x.json", "source_id": "https://x"}], lane="content")
        claimed = await store.claim(lane="content", limit=5)
        await store.complete(
            [item["id"] for item in claimed], claim_token=claimed[0]["claim_token"])
        return enqueued, claimed

    try:
        enqueued, claimed = asyncio.run(exercise())
        assert enqueued == 1
        assert len(claimed) == 1
        assert claimed[0]["payload"]["source_id"] == "https://x"
    finally:
        asyncio.run(store.close())


def test_attach_engine_recomputes_fast_path_target(tmp_path):
    first = tmp_path / "first.db"
    second = tmp_path / "second.db"

    async def build(path):
        from sqlalchemy.ext.asyncio import create_async_engine as _cae
        engine = _cae(f"sqlite+aiosqlite:///{path}")
        return engine

    store = SqliteQueueStore(f"sqlite+aiosqlite:///{first}")
    assert store._sqlite_path == str(first)

    async def exercise():
        await store.initialize()
        # Swap the engine out from under the store, exactly like a test
        # fixture re-binding a store to a fresh database.
        engine = await build(second)
        store.attach_engine(engine)
        assert store._sqlite_path == str(second), (
            "fast path must follow the attached engine, not the "
            "constructor's file")
        # The row must land in the engine the store now serves —
        # and claim() must be able to see it through that engine.
        await asyncio.to_thread(_ensure_schema, second)
        await store.enqueue([{"source_id": "https://y"}], lane="content")
        claimed = await store.claim(lane="content", limit=5)
        assert len(claimed) == 1
        assert claimed[0]["payload"]["source_id"] == "https://y"

    def _ensure_schema(path):
        con = sqlite3.connect(path)
        try:
            con.execute(
                "CREATE TABLE IF NOT EXISTS ensemble_queue_items ("
                "id INTEGER PRIMARY KEY AUTOINCREMENT, lane VARCHAR(64) NOT NULL, "
                "priority INTEGER NOT NULL, state VARCHAR(16) NOT NULL, "
                "payload JSON NOT NULL, attempts INTEGER NOT NULL, "
                "max_attempts INTEGER NOT NULL, claim_token VARCHAR(36), "
                "claimed_at DATETIME, claim_expires_at DATETIME, result JSON, "
                "fail_reason TEXT, created_at DATETIME NOT NULL, "
                "completed_at DATETIME)")
            con.commit()
        finally:
            con.close()

    try:
        asyncio.run(exercise())
    finally:
        asyncio.run(store.close())


def test_file_engine_takes_fast_path_and_format_matches(tmp_path):
    path = tmp_path / "queue.db"
    store = SqliteQueueStore(f"sqlite+aiosqlite:///{path}")
    assert store._sqlite_path == str(path)

    async def exercise():
        await store.initialize()
        await store.enqueue([{"source_id": "https://z"}], lane="graph",
                            priority=10)
        claimed = await store.claim(lane="graph", limit=5)
        assert len(claimed) == 1

    try:
        asyncio.run(exercise())
    finally:
        asyncio.run(store.close())

    # The fast-path row must be byte-compatible with SQLAlchemy's format:
    # readable through a plain connection, claimed through the engine.
    con = sqlite3.connect(path)
    try:
        lane, state, priority, payload = con.execute(
            "SELECT lane, state, priority, payload FROM ensemble_queue_items"
        ).fetchone()
        assert (lane, state, priority) == ("graph", "claimed", 10)
        assert '"source_id": "https://z"' in payload
    finally:
        con.close()
