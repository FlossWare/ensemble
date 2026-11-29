"""Shared async engine factory with SQLite write pragmas.

WAL + synchronous=NORMAL: readers never block the writer and commits
stop fsyncing per-transaction (checkpoints only). Durability contract:
on power loss the most recent commits may roll back — never corruption.
Re-runnable workloads (the corpus campaign, idempotent by content
hash) trade that window for ~10-100x write throughput. The ledger
database deliberately does NOT use this factory; it keeps synchronous
FULL as the maximally durable audit trail.
"""
from __future__ import annotations

from sqlalchemy import event
from sqlalchemy.ext.asyncio import AsyncEngine
from sqlalchemy.ext.asyncio import create_async_engine as _sqlalchemy_create_async_engine


def create_async_engine(url, **kwargs) -> AsyncEngine:
    engine = _sqlalchemy_create_async_engine(url, **kwargs)

    @event.listens_for(engine.sync_engine, "connect")
    def _sqlite_write_pragmas(dbapi_connection, connection_record):
        cursor = dbapi_connection.cursor()
        cursor.execute("PRAGMA journal_mode=WAL")
        cursor.execute("PRAGMA synchronous=NORMAL")
        # Throughput pragmas (campaign tuning, 2026-11-29): rarer
        # checkpoints, hot indexes in memory, memory-mapped reads.
        # Per-connection cache is kept modest because engines are pooled
        # (12 stores x pool) — 16MB each bounds worst-case at ~1GB.
        cursor.execute("PRAGMA wal_autocheckpoint=10000")
        cursor.execute("PRAGMA cache_size=-16384")
        cursor.execute("PRAGMA mmap_size=536870912")
        cursor.close()

    return engine
