"""Family graph store adapter — ensemble consuming graphdb-python-sqlite.

Bridges ensemble's async GraphStore protocol to the sync family
realization via asyncio.to_thread, with an asyncio.Lock serializing
access (the family store's sqlite connection is created with
check_same_thread=False but its internal lock is not async-aware).
"""
from __future__ import annotations

import asyncio
from typing import Any


class FamilyGraphStore:
    """Async adapter over graphdb_python_sqlite.SqliteGraphStore."""

    def __init__(self, database_url: str):
        from sqlalchemy.engine import make_url
        url = make_url(database_url)
        if url.get_backend_name() != "sqlite":
            raise ValueError(
                "FamilyGraphStore supports SQLite URLs only; got "
                f"{url.drivername!r}")
        self._store = None
        self._path = url.database
        if not self._path:
            raise ValueError("FamilyGraphStore requires a file-backed SQLite URL")
        self._lock = asyncio.Lock()

    async def _get(self):
        if self._store is None:
            def _create():
                from graphdb_sqlite.store import SqliteGraphStore
                return SqliteGraphStore(self._path)
            self._store = await asyncio.to_thread(_create)
        return self._store

    async def initialize(self) -> None:
        await self._get()  # lazy init under the lock

    async def close(self) -> None:
        if self._store is not None:
            try:
                await asyncio.to_thread(self._store.close)
            finally:
                self._store = None

    async def add_node(self, node_type: str, properties: dict[str, Any],
                       node_id: str | None = None) -> dict[str, Any]:
        async with self._lock:
            store = await self._get()
            return await asyncio.to_thread(
                store.add_node, node_type, properties, node_id)

    async def add_edge(self, source: str, target: str, edge_type: str,
                       properties: dict[str, Any],
                       edge_id: str | None = None) -> dict[str, Any]:
        async with self._lock:
            store = await self._get()
            return await asyncio.to_thread(
                store.add_edge, source, target, edge_type, properties, edge_id)

    async def get_node(self, node_id: str) -> dict[str, Any] | None:
        async with self._lock:
            store = await self._get()
            return await asyncio.to_thread(store.get_node, node_id)

    async def query_nodes(self, node_type: str | None,
                          properties: dict[str, Any]) -> list[dict[str, Any]]:
        async with self._lock:
            store = await self._get()
            return await asyncio.to_thread(
                store.query_nodes, node_type, properties)

    async def query_edges(self, from_type: str | None = None,
                          to_type: str | None = None,
                          relationship: str | None = None) -> list[dict[str, Any]]:
        async with self._lock:
            store = await self._get()
            return await asyncio.to_thread(
                store.query_edges, from_type, to_type, relationship)

    # Generation/cutover: the family store does NOT participate in
    # ensemble's generation tables. Calling these is a configuration
    # error — fail loudly, not silently (review finding C1).
    async def upsert_generation(self, *args, **kwargs) -> None:
        raise NotImplementedError(
            "FamilyGraphStore does not support generation operations; "
            "the family backend requires ENSEMBLE_SPLIT_GRAPH_DB=1 "
            "so the graph store owns its own database")

    async def delete_generation_source(self, *args, **kwargs) -> None:
        raise NotImplementedError(
            "FamilyGraphStore does not support generation operations")

    async def tombstone_generation_source(self, *args, **kwargs) -> None:
        raise NotImplementedError(
            "FamilyGraphStore does not support generation operations")
