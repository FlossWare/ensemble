#!/usr/bin/env python3
"""ensemble-gateway: public-corpus search API with the feedback loop.

Serves the PUBLIC corpus VM (ensemble-public-01-laptop-02).
Dual-port (user, 2026-11-30: read-only outside, ingest stays
inside): :8080 serves ONLY search (this is the port the router
forwards — nothing writeable is reachable from outside); :8081 adds
the ingest endpoint and is never forwarded. Endpoints on :8080:

  GET  /health                     — liveness (no auth)
  POST /api/v1/search              — {query, limit?, mode?} → hybrid
                                     (lexical BM25 + vector, RRF-fused),
                                     lexical, or vector hits
                                     (requires Authorization: Bearer
                                     <token>; per-IP rate limited)

Every search query is captured: appended to queries.jsonl AND enqueued
as a corpus doc under the deterministic id query://<sha256(query)> —
identical queries converge on one doc (idempotent upserts), so the
corpus grows with what people actually ask.

Stdlib-only (http.server) so the VM needs no pip installs. Runs as a
systemd service on :8080.
"""
from __future__ import annotations

import hashlib
import json
import os
import sys
import time
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

sys.path.insert(0, os.path.expanduser(
    "~/Development/github/FlossWare/silo-python-sqlite"))

import redis as redis_lib

from lexicalsearch_opensearch.store import OpenSearchLexicalStore
from queue_redis.store import RedisQueueStore
from vectordb_qdrant.store import QdrantVectorStore

TOKEN = os.environ.get(
    "ENSEMBLE_GATEWAY_TOKEN",
    "").strip()
EMBED_URL = os.environ.get("ENSEMBLE_EMBED_URL",
                           "http://192.168.1.21:8770")
EMBED_MODEL = "nomic-ai/nomic-embed-text-v1.5"
VM = os.environ.get("ENSEMBLE_VM_HOST",
                    "ensemble-public-01-laptop-02.flossware.com")
QUEUE_URL = os.environ.get(
    "ENSEMBLE_QUEUE_URL", f"redis://{VM}:6379/0")
LANE = "content"
MAX_INGEST_BYTES = 1024 * 1024
MAX_QUERY_CHARS = 2000
MAX_LIMIT = 50
SUBMISSIONS_DIR = "/var/lib/ensemble-gateway"
QUERIES_LOG = os.path.join(SUBMISSIONS_DIR, "queries.jsonl")

lexical = OpenSearchLexicalStore(f"http://{VM}:9200")
vector = QdrantVectorStore(f"http://{VM}:6333")
queue = RedisQueueStore(redis_lib.Redis.from_url(QUEUE_URL),
                        namespace="ensemble")


def _embed(text: str) -> list[float]:
    body = json.dumps({"texts": [text[:4000]]}).encode()
    req = urllib.request.Request(
        EMBED_URL + "/embeddings", data=body, method="POST",
        headers={"content-type": "application/json"})
    with urllib.request.urlopen(req, timeout=60) as r:
        d = json.loads(r.read())
    if not d.get("ok"):
        raise RuntimeError(d.get("error"))
    return d["embeddings"][0]


def _capture_query(query: str) -> None:
    """Feedback loop: queries become corpus docs (deterministic id →
    idempotent; identical questions converge to one doc)."""
    try:
        os.makedirs(SUBMISSIONS_DIR, exist_ok=True)
        with open(QUERIES_LOG, "a") as fh:
            fh.write(json.dumps({"q": query, "t": time.time()},
                                sort_keys=True) + "\n")
        sid = "query://" + hashlib.sha256(
            query.encode()).hexdigest()[:32]
        out = os.path.join(SUBMISSIONS_DIR,
                           hashlib.sha256(sid.encode()).hexdigest()[:16]
                           + ".json")
        if not os.path.exists(out):
            out_doc = {"url": sid, "title": f"query: {query[:120]}",
                       "content": query}
            tmp = out + ".tmp"
            with open(tmp, "w") as fh:
                json.dump(out_doc, fh, sort_keys=True)
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp, out)
        queue.enqueue([{"path": out, "source_id": sid,
                        "title": f"query: {query[:300]}"}],
                      lane=LANE, priority=100)
    except Exception:
        pass  # capture must never break the search


def _rrf(rankings: list[list[str]], k: int = 60) -> list[str]:
    scores: dict[str, float] = {}
    for ranking in rankings:
        for rank, item in enumerate(ranking):
            scores[item] = scores.get(item, 0.0) + 1.0 / (k + rank + 1)
    return sorted(scores, key=lambda i: -scores[i])


_RATE = {}  # ip -> [window_start, count]
_RATE_LIMIT = 30  # searches per minute per IP
_RATE_WINDOW = 60.0


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def _json(self, code: int, payload: dict) -> None:
        body = json.dumps(payload).encode()
        self.send_response(code)
        self.send_header("content-type", "application/json")
        self.send_header("content-length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _authed(self) -> bool:
        if not TOKEN:
            return True  # no token configured = open (LAN-only use)
        header = self.headers.get("authorization", "")
        return header == f"Bearer {TOKEN}"

    def _error(self, code: int, err_code: str, message: str) -> None:
        self._json(code, {"error": {"code": err_code, "message": message,
                                    "retryable": False},
                          "request_id": self.headers.get(
                              "x-request-id", "")})

    def do_GET(self) -> None:
        if self.path == "/health":
            self._json(200, {"ok": True, "service": "ensemble-gateway",
                             "vm": VM})
            return
        self._error(404, "not_found", "unknown path")

    def do_POST(self) -> None:
        if not self._authed():
            self._error(403, "local_access_denied",
                        "missing or invalid bearer token")
            return
        try:
            length = int(self.headers.get("content-length", "0"))
            if length > MAX_INGEST_BYTES + 65536:
                self._error(413, "request_too_large",
                            "body exceeds limit")
                return
            payload = json.loads(self.rfile.read(length) or b"{}")
        except Exception:
            self._error(400, "invalid_request", "body must be JSON")
            return
        if self.path == "/api/v1/search":
            self._search(payload)
        elif self.path == "/api/v1/ingest":
            if self.server.server_address[1] != INGEST_PORT:
                self._error(404, "not_found",
                            "ingest is not served on this port")
                return
            self._ingest(payload)
        else:
            self._error(404, "not_found", "unknown path")

    def _search(self, payload: dict) -> None:
        query = payload.get("query")
        if not isinstance(query, str) or not query.strip():
            self._error(400, "invalid_parameter",
                        "query must be a non-empty string")
            return
        query = query.strip()[:MAX_QUERY_CHARS]
        ip = self.client_address[0]
        now = time.time()
        window = _RATE.get(ip)
        if window is None or now - window[0] > _RATE_WINDOW:
            _RATE[ip] = [now, 1]
        else:
            window[1] += 1
            if window[1] > _RATE_LIMIT:
                self._error(429, "rate_limited",
                            f"max {_RATE_LIMIT} searches/min")
                return
        limit = payload.get("limit", 10)
        if isinstance(limit, bool) or not isinstance(limit, int) \
                or not 1 <= limit <= MAX_LIMIT:
            limit = 10
        mode = payload.get("mode", "hybrid")
        if mode not in ("hybrid", "lexical", "vector"):
            self._error(400, "invalid_parameter",
                        "mode must be hybrid|lexical|vector")
            return
        try:
            lexical_hits, vector_hits = [], []
            if mode in ("hybrid", "lexical"):
                lexical_hits = lexical.query(
                    "knowledge_chunks", "default", query, limit)
            if mode in ("hybrid", "vector"):
                qv = _embed(query)
                vector_hits = vector.query(
                    "knowledge_chunks", EMBED_MODEL, qv, limit)
        except Exception as exc:
            self._error(503, "service_unavailable", str(exc)[:200])
            return
        if mode == "lexical":
            hits = lexical_hits
        elif mode == "vector":
            hits = vector_hits
        else:
            order = _rrf([[h["id"] for h in lexical_hits],
                          [h["id"] for h in vector_hits]])
            by_id = {h["id"]: h for h in lexical_hits + vector_hits}
            hits = [by_id[i] for i in order[:limit]
                    if i in by_id]
        _capture_query(query)
        self._json(200, {"query": query, "mode": mode,
                         "hits": hits, "count": len(hits)})

    def _ingest(self, payload: dict) -> None:
        content = payload.get("content")
        title = payload.get("title", "")
        url = payload.get("url")
        if not isinstance(content, str) or not content.strip():
            self._error(400, "invalid_parameter",
                        "content must be a non-empty string")
            return
        if len(content.encode()) > MAX_INGEST_BYTES:
            self._error(413, "request_too_large",
                        f"content exceeds {MAX_INGEST_BYTES} bytes")
            return
        if not isinstance(title, str):
            title = ""
        if url is not None and not isinstance(url, str):
            url = None
        digest = hashlib.sha256(content.encode()).hexdigest()[:32]
        sid = url or f"submission://{digest}"
        out = os.path.join(SUBMISSIONS_DIR, digest + ".json")
        if not os.path.exists(out):
            doc = {"url": sid, "title": title or "submission",
                   "content": content}
            tmp = out + ".tmp"
            with open(tmp, "w") as fh:
                json.dump(doc, fh, sort_keys=True)
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp, out)
        queue.enqueue([{"path": out, "source_id": sid,
                        "title": (title or "submission")[:300]}],
                      lane=LANE, priority=100)
        self._json(200, {"ok": True, "source_id": sid,
                         "enqueued": True})

    def log_message(self, fmt: str, *args) -> None:
        pass  # no raw query logging by default


if __name__ == "__main__":
    if not TOKEN:
        print("WARNING: ENSEMBLE_GATEWAY_TOKEN unset — search is OPEN; "
              "rate limit is the only guard", file=sys.stderr)
    port = int(os.environ.get("ENSEMBLE_GATEWAY_PORT", "8080"))
    INGEST_PORT = int(os.environ.get("ENSEMBLE_GATEWAY_INGEST_PORT",
                                     "8081"))
    search_server = ThreadingHTTPServer(("0.0.0.0", port), Handler)
    ingest_server = ThreadingHTTPServer(("0.0.0.0", INGEST_PORT),
                                        Handler)
    import threading
    threading.Thread(target=ingest_server.serve_forever,
                     daemon=True).start()
    print(f"ensemble-gateway: search :{port} (forwarded, read-only), "
          f"ingest :{INGEST_PORT} (LAN-only, never forwarded), "
          f"vm={VM}", flush=True)
    search_server.serve_forever()
