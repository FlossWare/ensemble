"""Family queue store adapter — ensemble consuming queue-python-sqlite.

Bridges ensemble's async QueueStore protocol to the sync family
realization. Lock-on-init/close, operations unlocked (matching the
proven FamilyGraphStore pattern).
"""
from __future__ import annotations

import asyncio
from typing import Any


class FamilyQueueStore:
    """Async adapter over queue_python_sqlite.SqliteQueueStore."""

    def __init__(self, database_url: str):
        from sqlalchemy.engine import make_url
        try:
            url = make_url(database_url)
        except Exception as exc:
            raise ValueError(f"invalid database URL: {exc}") from exc
        if url.get_backend_name() != "sqlite" or not url.database:
            raise ValueError(
                "FamilyQueueStore requires a file-backed SQLite URL")
        self._store = None
        self._path = url.database
        self._lock = asyncio.Lock()

    async def _get(self):
        async with self._lock:
            if self._store is None:
                def _create():
                    from queue_sqlite.store import SqliteQueueStore
                    return SqliteQueueStore(self._path)
                self._store = await asyncio.to_thread(_create)
            return self._store

    async def initialize(self) -> None:
        await self._get()

    async def close(self) -> None:
        async with self._lock:
            if self._store is not None:
                try:
                    await asyncio.to_thread(self._store.close)
                finally:
                    self._store = None

    async def enqueue(self, items: list[dict[str, Any]], *, lane: str,
                      priority: int = 100, max_attempts: int = 3) -> int:
        store = await self._get()
        return await asyncio.to_thread(
            store.enqueue, items, lane=lane, priority=priority,
            max_attempts=max_attempts)

    async def claim(self, *, lane: str, limit: int = 50,
                    claim_timeout_seconds: int = 600) -> list[dict[str, Any]]:
        store = await self._get()
        return await asyncio.to_thread(
            store.claim, lane=lane, limit=limit,
            claim_timeout_seconds=claim_timeout_seconds)

    async def complete(self, ids: list[int], *, claim_token: str,
                       result: dict[str, Any] | None = None) -> int:
        store = await self._get()
        return await asyncio.to_thread(
            store.complete, ids, claim_token=claim_token, result=result)

    async def fail(self, ids: list[int], *, claim_token: str,
                   reason: str = "") -> int:
        store = await self._get()
        return await asyncio.to_thread(
            store.fail, ids, claim_token=claim_token, reason=reason)

    async def stats(self, *, lane: str | None = None) -> dict[str, Any]:
        store = await self._get()
        return await asyncio.to_thread(store.stats, lane=lane)
