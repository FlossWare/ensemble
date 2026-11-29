"""Ledger v1 REST surface and audit wiring for Ensemble.

Mounts the FlossWare Ledger v1 contract (specification at
FlossWare/ledger) into Ensemble's single application: append, read,
export, and import over an append-only record history, backed by the
stdlib SQLite reference store. Ensemble's queue lifecycle writes audit
records here, giving campaign operations a portable, replayable
history — the first real consumer of the ledger contract.

The ledger database is a sibling file of Ensemble's main database
(ensemble-ledger.db) so record history stays independent of the
application schema and its migrations.
"""
from __future__ import annotations

import os
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from fastapi import FastAPI, Request
from starlette.concurrency import run_in_threadpool
from fastapi.responses import JSONResponse

from ledger_python.core import (MEDIA_APPEND_RESULT, MEDIA_ERROR, MEDIA_EXPORT,
                         MEDIA_RECORD, MEDIA_RECORDS, LedgerError)
from ledger_python_sqlite.store import SqliteLedgerStore

QUEUE_NAMESPACE = "ensemble.queue"


def create_ledger_store(database_url: str | None = None) -> SqliteLedgerStore:
    from .config import resolve_database_url
    resolved = resolve_database_url(database_url)
    # resolve_database_url returns a sqlite+aiosqlite URL; the ledger store
    # is stdlib sqlite3 and takes a plain filesystem path. Parse the URL
    # rather than splitting strings (hardening from review).
    from urllib.parse import urlsplit
    path = urlsplit(resolved).path or resolved
    ledger_path = str(Path(path).with_name(
        Path(path).stem + "-ledger.db"))
    return SqliteLedgerStore(ledger_path, ledger_id="ensemble")


async def audit_queue_event(store: SqliteLedgerStore, lane: str, event: str,
                           detail: dict[str, Any]) -> None:
    """Append one queue-lifecycle audit record (best-effort by callers)."""
    await run_in_threadpool(store.append, {
        "record_id": str(uuid.uuid4()),
        "namespace": QUEUE_NAMESPACE,
        "stream_id": f"lane/{lane}",
        "event_type": f"queue.{event}",
        "event_version": 1,
        "occurred_at": datetime.now(timezone.utc).isoformat(
            timespec="milliseconds").replace("+00:00", "Z"),
        "payload": detail,
        "metadata": {},
    })


def _check_content_type(request: Request) -> None:
    content_type = request.headers.get("content-type", "").split(";")[0].strip()
    if content_type and content_type not in (
            "application/vnd.flossware.ledger-append.v1+json", "application/json"):
        raise LedgerError("unsupported_media_type",
                          f"content type {content_type} is not supported", 415)


def _check_accept(request: Request, allowed: tuple[str, ...]) -> None:
    """Media-range parsing per RFC 9110 basics: exact types, type/*,
    */*, and q=0 exclusion. Substring matching previously accepted
    unrelated types that merely contained an allowed value."""
    accept = request.headers.get("accept", "")
    if not accept:
        return
    acceptable = False
    for part in accept.split(","):
        entry = part.split(";", 1)
        media_range = entry[0].strip().lower()
        if not media_range:
            continue
        params = {}
        for item in entry[1].split(";") if len(entry) > 1 else []:
            key, _, value = item.strip().partition("=")
            params[key.strip().lower()] = value.strip()
        quality = float(params.get("q", "1"))
        if quality == 0:
            continue  # explicitly excluded
        if media_range == "*/*" or media_range == "application/*" or \
                media_range in {value.lower() for value in allowed}:
            acceptable = True
    if not acceptable:
        raise LedgerError("not_acceptable",
                          "no acceptable response media type", 406)


def mount_ledger_routes(app: FastAPI, store: SqliteLedgerStore) -> None:
    @app.exception_handler(LedgerError)
    async def _ledger_error(request: Request, exc: LedgerError):
        return JSONResponse(status_code=exc.status,
                            content=exc.representation(),
                            media_type=MEDIA_ERROR)

    @app.post("/api/v1/records", tags=["ledger"])
    async def _json_body(request: Request):
        try:
            return await request.json()
        except Exception as exc:
            raise LedgerError("invalid_json",
                              "request body is not valid JSON", 400) from exc

    async def ledger_append(request: Request):
        _check_content_type(request)
        _check_accept(request, (MEDIA_APPEND_RESULT, MEDIA_RECORD))
        body = await _json_body(request)
        if isinstance(body, list):
            results = await run_in_threadpool(store.append_batch, body)
            return JSONResponse(status_code=201, media_type=MEDIA_RECORDS,
                                content={"ok": True, "records": results})
        expected = body.get("expected_stream_sequence") \
            if isinstance(body, dict) else None
        result = await run_in_threadpool(store.append, body,
                                         expected_stream_sequence=expected)
        existing = result.pop("_existing", False)
        return JSONResponse(
            status_code=200 if existing else 201,
            media_type=MEDIA_APPEND_RESULT,
            content={"ok": True, "existing": existing, "record": result})

    @app.get("/api/v1/records/{record_id}", tags=["ledger"])
    async def ledger_get(record_id: str, request: Request):
        _check_accept(request, (MEDIA_RECORD,))
        return JSONResponse(status_code=200, media_type=MEDIA_RECORD,
                            content=await run_in_threadpool(store.get, record_id))

    @app.get("/api/v1/records", tags=["ledger"])
    async def ledger_read(namespace: str | None = None,
                          stream_id: str | None = None,
                          after_sequence: int = 0,
                          through_sequence: int | None = None,
                          after_position: int = 0,
                          through_position: int | None = None,
                          limit: int | None = None,
                          cursor: str | None = None, request: Request = None):
        _check_accept(request, (MEDIA_RECORDS,))
        if namespace is not None and stream_id is not None:
            result = store.read_stream(
                namespace, stream_id, after_sequence=after_sequence,
                through_sequence=through_sequence, limit=limit, cursor=cursor)
        elif namespace is not None or stream_id is not None:
            raise LedgerError("invalid_request",
                              "namespace and stream_id must be supplied together", 400)
        else:
            result = store.read_positions(
                after_position=after_position,
                through_position=through_position, limit=limit, cursor=cursor)
        return JSONResponse(status_code=200, media_type=MEDIA_RECORDS,
                            content=result)

    @app.get("/api/v1/export", tags=["ledger"])
    async def ledger_export(request: Request, namespace: str | None = None,
                            stream_id: str | None = None,
                            after_position: int = 0):
        _check_accept(request, (MEDIA_EXPORT,))
        return JSONResponse(
            status_code=200, media_type=MEDIA_EXPORT,
            content=await run_in_threadpool(
                store.export, namespace=namespace, stream_id=stream_id,
                                 after_position=after_position))

    @app.post("/api/v1/import", tags=["ledger"])
    async def ledger_import(request: Request):
        _check_content_type(request)
        document = await _json_body(request)
        return JSONResponse(
            status_code=200, media_type=MEDIA_APPEND_RESULT,
            content=await run_in_threadpool(store.import_records, document))
