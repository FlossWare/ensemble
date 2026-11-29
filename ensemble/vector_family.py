"""Family vector store adapter — ensemble consuming vectordb family repos.

Bridges ensemble's async VectorStore protocol to the sync family
realizations. Lock-on-init/close, operations unlocked (matching the
proven FamilyGraphStore pattern — the family store's internal
threading safety is sufficient; the asyncio lock protects init/close
races, not operation concurrency).
"""
from __future__ import annotations

import asyncio
from typing import Any


class FamilyVectorStore:
    """Async adapter over vectordb family stores (sqlite or lancedb)."""

    def __init__(self, database_url: str, backend: str = "sqlite"):
        from sqlalchemy.engine import make_url
        try:
            url = make_url(database_url)
        except Exception as exc:
            raise ValueError(f"invalid database URL: {exc}") from exc
        if url.get_backend_name() != "sqlite" or not url.database:
            raise ValueError(
                "FamilyVectorStore requires a file-backed SQLite URL")
        backend = backend.lower().strip()
        if backend not in ("sqlite", "lancedb"):
            raise ValueError(
                f"ENSEMBLE_VECTOR_BACKEND family-{backend!r} is unknown; "
                "use family-sqlite or family-lancedb")
        self._backend = backend
        self._store = None
        if backend == "lancedb":
            # LanceDB takes a DIRECTORY, not a file: derive a sibling dir
            import pathlib
            db_file = pathlib.Path(url.database)
            self._path = str(db_file.parent / (db_file.stem + "-lancedb"))
        else:
            self._path = url.database
        self._lock = asyncio.Lock()
        # Track models per collection from upsert calls (the family store
        # rejects model mismatches; we remember what we were told)
        self._models: dict[str, str] = {}

    async def _get(self):
        async with self._lock:
            if self._store is None:
                def _create():
                    if self._backend == "lancedb":
                        from vectordb_lancedb.store import LanceVectorStore
                        return LanceVectorStore(self._path)
                    from vectordb_sqlite.store import SqliteVectorStore
                    return SqliteVectorStore(self._path)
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

    async def upsert(self, name: str, model: str, dimensions: int,
                     items: list[dict[str, Any]]) -> int:
        self._models[name] = model
        records = [{"id": i["id"], "vector": i["embedding"],
                    "text": i.get("document", ""),
                    "metadata": i.get("metadata", {})}
                   for i in items]
        store = await self._get()
        return await asyncio.to_thread(
            store.upsert, name, model, dimensions, records)

    async def query(self, name: str, embedding: list[float],
                    top_k: int) -> list[dict[str, Any]]:
        store = await self._get()
        model = self._models.get(name, "unknown")
        results = await asyncio.to_thread(
            store.query, name, model, embedding, top_k)
        # Map family results to ensemble's shape; omit missing scores
        # rather than defaulting to 0 (review finding: 0 means "no
        # similarity", not "unknown")
        out = []
        for r in results:
            item = {"id": r["id"], "document": r.get("text", ""),
                    "metadata": r.get("metadata", {})}
            if "score" in r:
                item["score"] = r["score"]
            out.append(item)
        return out

    async def delete_superseded(self, name: str, url: str,
                                keep_sha256: str) -> int:
        # Ensemble's superseded-cleanup is content-hash-based; the family
        # stores only support source-based deletion. Fail loudly rather
        # than silently deleting the wrong records (review finding).
        raise NotImplementedError(
            "FamilyVectorStore does not support hash-based superseded "
            "cleanup; the family backend requires the split-store "
            "deployment where ensemble's built-in store handles "
            "superseded deletion")

    # Generation operations: not supported by family stores
    async def upsert_generation(self, *args, **kwargs) -> int:
        raise NotImplementedError(
            "FamilyVectorStore does not support generation operations")

    async def query_generation(self, *args, **kwargs) -> list:
        raise NotImplementedError(
            "FamilyVectorStore does not support generation operations")

    async def delete_generation_source(self, *args, **kwargs) -> None:
        raise NotImplementedError(
            "FamilyVectorStore does not support generation operations")
