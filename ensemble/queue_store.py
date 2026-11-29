"""Durable bulk-work queue for corpus-scale ingestion.

Implements the claim/complete/fail protocol proven by the 2026-11-27/28
harvest campaign (42,650 items drained crash-safely) as an Ensemble
capability: item-granular lanes, priorities, attempt budgets with
terminal failure, and expiring claims — all on SQLite, so memory is
O(active working set), not O(corpus size). The campaign's POC queue
retained every item in RAM forever (482K enqueued items OOM-killed the
host); that failure mode is structurally impossible here.
"""
from __future__ import annotations

import asyncio
import os
from datetime import datetime, timedelta, timezone
from typing import Any, Protocol
from uuid import uuid4

from sqlalchemy import Column, DateTime, Index, Integer, JSON, MetaData, String, Table, Text, and_, func, select, update
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.ext.asyncio import AsyncEngine
from .dbengine import create_async_engine
from sqlalchemy.engine import make_url

from .partitioning import PartitionedAsyncEngine


queue_metadata = MetaData()

queue_items = Table(
    "ensemble_queue_items",
    queue_metadata,
    Column("id", Integer, primary_key=True, autoincrement=True),
    # lane: processing stage ('content', 'entities', 'enrichment', ...)
    Column("lane", String(64), nullable=False),
    Column("priority", Integer, nullable=False, default=100),
    # state: pending | claimed | done | failed
    Column("state", String(16), nullable=False, default="pending"),
    Column("payload", JSON, nullable=False),
    Column("attempts", Integer, nullable=False, default=0),
    Column("max_attempts", Integer, nullable=False, default=3),
    Column("claim_token", String(36), nullable=True),
    Column("claimed_at", DateTime(timezone=True), nullable=True),
    Column("claim_expires_at", DateTime(timezone=True), nullable=True),
    Column("result", JSON, nullable=True),
    Column("fail_reason", Text, nullable=True),
    Column("created_at", DateTime(timezone=True), nullable=False),
    Column("completed_at", DateTime(timezone=True), nullable=True),
)
Index(
    "ix_ensemble_queue_claim",
    queue_items.c.lane,
    queue_items.c.state,
    queue_items.c.priority,
    queue_items.c.id,
)

DEFAULT_CLAIM_TIMEOUT_SECONDS = 600


def _now() -> datetime:
    return datetime.now(timezone.utc)


class QueueStore(Protocol):
    async def initialize(self) -> None: ...
    async def close(self) -> None: ...
    async def enqueue(self, items: list[dict[str, Any]], *, lane: str,
                      priority: int = 100, max_attempts: int = 3) -> int: ...
    async def claim(self, *, lane: str, limit: int = 50,
                    claim_timeout_seconds: int = DEFAULT_CLAIM_TIMEOUT_SECONDS) -> list[dict[str, Any]]: ...
    async def complete(self, ids: list[int], *, claim_token: str,
                       result: dict[str, Any] | None = None) -> int: ...
    async def fail(self, ids: list[int], *, claim_token: str,
                   reason: str = "") -> int: ...
    async def stats(self, *, lane: str | None = None) -> dict[str, Any]: ...


class SqliteQueueStore:
    @staticmethod
    def _resolve_sqlite_path(engine: Any) -> str | None:
        """Fast-path eligibility: only a plain on-disk SQLite file.

        In-memory forms (None, '', ':memory:', file: URIs) and URLs with
        query parameters fall back to the SQLAlchemy path — a stdlib
        connection would open a private empty database (review finding 1)
        or mis-handle the URI.
        """
        url_obj = getattr(engine, "url", None)
        if url_obj is None:
            return None
        url = make_url(url_obj)
        if url.query:
            return None
        database = url.database
        if not database or database == ":memory:" or database.startswith("file:"):
            return None
        return database

    def _enqueue_sync(self, rows: list[dict[str, Any]]) -> None:
        import json as _json
        import sqlite3 as _sqlite3
        # Formats must match what SQLAlchemy's SQLite dialect writes:
        # JSON payloads as json.dumps, datetimes as
        # "YYYY-MM-DD HH:MM:SS.ffffff" UTC wall time (claim() compares
        # claim_expires_at strings against the same format).
        # Errors surface as sqlite3.* instead of sqlalchemy.exc.* —
        # both are internal errors to callers (HTTP 500 either way).
        con = _sqlite3.connect(self._sqlite_path)
        try:
            # WAL is already enabled by the shared engine factory; the
            # pragma is idempotent and makes this connection's safety
            # explicit rather than inherited (review finding 4).
            con.execute("PRAGMA journal_mode=WAL")
            con.execute("PRAGMA synchronous=NORMAL")
            con.executemany(
                "INSERT INTO ensemble_queue_items "
                "(lane, priority, state, payload, attempts, max_attempts, "
                "created_at) VALUES (?, ?, 'pending', ?, 0, ?, ?)",
                [(row["lane"], row["priority"], _json.dumps(row["payload"]),
                  row["max_attempts"],
                  row["created_at"].strftime("%Y-%m-%d %H:%M:%S.%f"))
                 for row in rows])
            con.commit()
        finally:
            con.close()

    def __init__(self, database_url: str | None = None):
        explicit = database_url or os.getenv("ENSEMBLE_DATABASE_URL")
        if explicit:
            url = make_url(explicit)
            if url.get_backend_name() == "sqlite":
                url = url.set(drivername="sqlite+aiosqlite")
            self._engine: AsyncEngine = create_async_engine(url)
        else:
            self._engine = PartitionedAsyncEngine()
        self._owns_engine = True
        # File path for the stdlib fast path in enqueue(): SQLAlchemy's
        # async bridge runs bind-param compilation and payload JSON
        # encoding on the CALLING thread (the server's event loop), so a
        # 1000-item campaign enqueue blocked every concurrent ingest
        # request (2026-11-29 rate drop 450 -> 175 docs/min).
        self._sqlite_path = self._resolve_sqlite_path(self._engine)

    def attach_engine(self, engine: AsyncEngine) -> None:
        if self._owns_engine:
            import asyncio
            try:
                asyncio.get_running_loop().create_task(self._engine.dispose())
            except RuntimeError:
                pass  # no loop: caller disposes; leak noted in review
        self._engine = engine
        self._owns_engine = False
        # Recompute: the fast path must follow the CURRENT engine — a
        # stale file path would write items no consumer can see (review
        # finding 2).
        self._sqlite_path = self._resolve_sqlite_path(engine)

    async def initialize(self) -> None:
        async with self._engine.begin() as conn:
            await conn.run_sync(queue_metadata.create_all)

    async def close(self) -> None:
        if self._owns_engine:
            await self._engine.dispose()

    async def enqueue(self, items: list[dict[str, Any]], *, lane: str,
                      priority: int = 100, max_attempts: int = 3) -> int:
        if not items:
            return 0
        now = _now()
        rows = [
            {"lane": lane, "priority": priority, "state": "pending",
             "payload": item, "attempts": 0, "max_attempts": max_attempts,
             "created_at": now}
            for item in items
        ]
        if self._sqlite_path:
            # Fast path: stdlib sqlite3 inside a worker thread — the
            # compile/encode work never touches the event loop, and
            # concurrent ingest requests are not blocked behind bulk
            # enqueues (see _enqueue_sync). WAL lets this connection
            # write alongside the aiosqlite engine safely.
            await asyncio.to_thread(self._enqueue_sync, rows)
        else:
            async with self._engine.begin() as conn:
                await conn.execute(
                    sqlite_insert(queue_items).values(rows))
        return len(rows)

    async def claim(self, *, lane: str, limit: int = 50,
                    claim_timeout_seconds: int = DEFAULT_CLAIM_TIMEOUT_SECONDS) -> list[dict[str, Any]]:
        if limit <= 0:
            return []
        now = _now()
        token = uuid4().hex
        async with self._engine.begin() as conn:
            # Recover expired claims first, so a crashed worker's items
            # return to the pool. Expiry is judged per row against the
            # lease the CLAIMING call recorded (claim_expires_at), never
            # against the current caller's lease length: a short-lease
            # claim on one lane must not expire another lane's long
            # leases (review finding, 2026-11-28).
            expired = and_(queue_items.c.state == "claimed",
                           queue_items.c.claim_expires_at.is_not(None),
                           queue_items.c.claim_expires_at < now)
            await conn.execute(
                update(queue_items).values(attempts=queue_items.c.attempts + 1)
                .where(expired))
            await conn.execute(
                update(queue_items).values(
                    state="failed", claim_token=None,
                    fail_reason="claim expired; attempts exhausted")
                .where(expired, queue_items.c.attempts >= queue_items.c.max_attempts))
            await conn.execute(
                update(queue_items).values(
                    state="pending", claim_token=None, claimed_at=None)
                .where(expired))
            # Claim up to `limit` pending items, priority first, FIFO
            # within a priority. The transaction (SQLite serializes
            # writers) makes the select-then-update atomic against
            # concurrent claims.
            rows = (await conn.execute(
                select(queue_items.c.id)
                .where(queue_items.c.lane == lane,
                       queue_items.c.state == "pending")
                .order_by(queue_items.c.priority, queue_items.c.id)
                .limit(limit))).fetchall()
            ids = [row[0] for row in rows]
            if not ids:
                return []
            await conn.execute(
                update(queue_items).values(
                    state="claimed", claim_token=token, claimed_at=now,
                    claim_expires_at=now + timedelta(
                        seconds=claim_timeout_seconds))
                .where(queue_items.c.id.in_(ids),
                       queue_items.c.state == "pending"))
            claimed = (await conn.execute(
                select(queue_items)
                .where(queue_items.c.id.in_(ids),
                       queue_items.c.claim_token == token)
                .order_by(queue_items.c.priority, queue_items.c.id))).fetchall()
        return [
            {"id": row.id, "lane": row.lane, "priority": row.priority,
             "attempts": row.attempts, "max_attempts": row.max_attempts,
             "claim_token": row.claim_token, "payload": row.payload}
            for row in claimed
        ]

    async def complete(self, ids: list[int], *, claim_token: str,
                       result: dict[str, Any] | None = None) -> int:
        if not ids:
            return 0
        now = _now()
        async with self._engine.begin() as conn:
            res = await conn.execute(
                update(queue_items).values(
                    state="done", claim_token=None, claimed_at=None, claim_expires_at=None,
                    result=result, completed_at=now)
                .where(queue_items.c.id.in_(ids),
                       queue_items.c.state == "claimed",
                       queue_items.c.claim_token == claim_token))
            return res.rowcount

    async def fail(self, ids: list[int], *, claim_token: str,
                   reason: str = "") -> int:
        if not ids:
            return 0
        now = _now()
        reason = reason[:4096]
        released = 0
        async with self._engine.begin() as conn:
            # exhausted attempts -> terminal failure
            await conn.execute(
                update(queue_items).values(
                    attempts=queue_items.c.attempts + 1)
                .where(queue_items.c.id.in_(ids),
                       queue_items.c.state == "claimed",
                       queue_items.c.claim_token == claim_token))
            res = await conn.execute(
                update(queue_items).values(
                    state="failed", claim_token=None, claimed_at=None, claim_expires_at=None,
                    fail_reason=reason, completed_at=now)
                .where(queue_items.c.id.in_(ids),
                       queue_items.c.state == "claimed",
                       queue_items.c.claim_token == claim_token,
                       queue_items.c.attempts >= queue_items.c.max_attempts))
            released = res.rowcount
            res = await conn.execute(
                update(queue_items).values(
                    state="pending", claim_token=None, claimed_at=None, claim_expires_at=None,
                    fail_reason=reason)
                .where(queue_items.c.id.in_(ids),
                       queue_items.c.state == "claimed",
                       queue_items.c.claim_token == claim_token))
            released += res.rowcount
        return released

    async def stats(self, *, lane: str | None = None) -> dict[str, Any]:
        async with self._engine.begin() as conn:
            stmt = select(queue_items.c.lane, queue_items.c.state,
                          func.count(queue_items.c.id)).group_by(
                          queue_items.c.lane, queue_items.c.state)
            if lane is not None:
                stmt = stmt.where(queue_items.c.lane == lane)
            rows = (await conn.execute(stmt)).fetchall()
        out: dict[str, Any] = {}
        for row_lane, state, count in rows:
            lane_stats = out.setdefault(row_lane, {})
            lane_stats[state] = count
        return out


class InMemoryQueueStore:
    """Test-only queue with the same semantics, including claim expiry."""

    def __init__(self):
        self._items: dict[int, dict[str, Any]] = {}
        self._next_id = 1

    async def initialize(self) -> None: ...
    async def close(self) -> None: ...

    async def enqueue(self, items, *, lane: str, priority: int = 100,
                      max_attempts: int = 3) -> int:
        now = _now()
        for item in items:
            self._items[self._next_id] = {
                "id": self._next_id, "lane": lane, "priority": priority,
                "state": "pending", "payload": item, "attempts": 0,
                "max_attempts": max_attempts, "claim_token": None,
                "claimed_at": None, "result": None, "fail_reason": None,
                "created_at": now, "completed_at": None,
            }
            self._next_id += 1
        return len(items)

    async def claim(self, *, lane: str, limit: int = 50,
                    claim_timeout_seconds: int = DEFAULT_CLAIM_TIMEOUT_SECONDS):
        now = _now()
        cutoff = now - timedelta(seconds=claim_timeout_seconds)
        for item in self._items.values():
            if (item["state"] == "claimed" and item.get("claim_expires_at")
                    and item["claim_expires_at"] < now):
                item["attempts"] += 1
                item["state"] = ("failed"
                                 if item["attempts"] >= item["max_attempts"]
                                 else "pending")
                item["claim_token"] = None
                item["claimed_at"] = None
                if item["state"] == "failed":
                    item["fail_reason"] = "claim expired; attempts exhausted"
        pending = sorted(
            (i for i in self._items.values()
             if i["lane"] == lane and i["state"] == "pending"),
            key=lambda i: (i["priority"], i["id"]))[:limit]
        token = uuid4().hex
        for item in pending:
            item["state"] = "claimed"
            item["claim_token"] = token
            item["claimed_at"] = now
            item["claim_expires_at"] = now + timedelta(
                seconds=claim_timeout_seconds)
        return [{k: item[k] for k in
                 ("id", "lane", "priority", "attempts", "max_attempts",
                  "claim_token", "payload")}
                for item in pending]

    async def complete(self, ids, *, claim_token: str,
                       result: dict[str, Any] | None = None) -> int:
        n = 0
        for item_id in ids:
            item = self._items.get(item_id)
            if (item and item["state"] == "claimed"
                    and item["claim_token"] == claim_token):
                item["state"] = "done"
                item["claim_token"] = None
                item["claimed_at"] = None
                item["result"] = result
                item["completed_at"] = _now()
                n += 1
        return n

    async def fail(self, ids, *, claim_token: str, reason: str = "") -> int:
        n = 0
        for item_id in ids:
            item = self._items.get(item_id)
            if (item and item["state"] == "claimed"
                    and item["claim_token"] == claim_token):
                item["attempts"] += 1
                item["fail_reason"] = reason[:4096]
                item["state"] = ("failed"
                                 if item["attempts"] >= item["max_attempts"]
                                 else "pending")
                item["claim_token"] = None
                item["claimed_at"] = None
                item["completed_at"] = _now() if item["state"] == "failed" else None
                n += 1
        return n

    async def stats(self, *, lane: str | None = None):
        out: dict[str, Any] = {}
        for item in self._items.values():
            if lane is not None and item["lane"] != lane:
                continue
            out.setdefault(item["lane"], {})
            out[item["lane"]][item["state"]] = \
                out[item["lane"]].get(item["state"], 0) + 1
        return out
