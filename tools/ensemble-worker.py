#!/usr/bin/env python3
"""ensemble-worker: multi-lane rebuild ingestion on laptop-02.

Lanes (the GPU is the ONLY serialized stage — everything else runs
parallel):

  content  (CPU): read corpus file -> chunk -> OpenSearch + Neo4j
           document node + coverage mark -> re-enqueue to the vector
           and entities lanes. Lexical search is usable as soon as
           this lane drains, independent of embedding.
  vector   (GPU): re-read + re-chunk (chunk_text is deterministic, so
           identical chunks without shipping text through the queue)
           -> embed via openvino-GPU :8770 -> Qdrant.
  entities (CPU): re-read, extract entities (URLs, emails, issue
           keys, code identifiers) -> Neo4j entity nodes + mention
           edges, batched.

Usage: ensemble-worker.py content|vector|entities [worker_id]
"""
from __future__ import annotations

import json
import os
import re
import sys
import time
from pathlib import Path

sys.path.insert(0, os.path.expanduser(
    "~/Development/github/FlossWare/silo-python-sqlite"))

import redis as redis_lib

def _redis_client(url: str):
    return redis_lib.Redis.from_url(
        url, socket_connect_timeout=10, socket_timeout=60,
        health_check_interval=30)

from graphdb_neo4j.store import Neo4jGraphStore
from lexicalsearch_opensearch.store import OpenSearchLexicalStore
from queue_redis.store import RedisQueueStore
from silo_sqlite.url_master import SqliteUrlMaster
from vectordb_qdrant.store import QdrantVectorStore

QUEUE_URL = os.environ.get(
    "ENSEMBLE_QUEUE_URL",
    "redis://ensemble-01-laptop-02.flossware.com:6379/0")
EMBED_URL = os.environ.get("ENSEMBLE_EMBED_URL", "http://127.0.0.1:8770")
VM = os.environ.get("ENSEMBLE_VM_HOST",
                    "ensemble-01-laptop-02.flossware.com")
EMBED_MODEL = "nomic-ai/nomic-embed-text-v1.5"
DIMS = 768
CHUNK_CHARS = 1500
CHUNK_OVERLAP = 200
CLAIM_LIMIT = 25
MAX_CHUNKS_PER_DOC = 2000  # F6: bound pathological documents
MASTER_DB = os.environ.get(
    "ENSEMBLE_REBUILD_MASTER",
    os.path.expanduser("~/.FlossWare/ledger/ensemble-rebuild/"
                       "url-master.db"))

# extractor v2 (ce-srr 2026-11-30): anchored email (F1 quadratic
# fix), URL junk-trim + canonicalization (F3), CVE-safe issue keys
# with denylist + dedicated cve kind (F4), letter-TLD emails (F5)
EXTRACTOR_VERSION = 2
_RE_URL = re.compile(r"https?://[^\s\"'<>()\[\]{}`*|]+")
_RE_EMAIL = re.compile(
    r"(?<![\w.+-])[\w.+-]{1,64}@(?:[A-Za-z0-9-]+\.)+[A-Za-z]{2,}\b")
_RE_ISSUE = re.compile(r"\b([A-Z]{2,10})-(\d{2,8})(?!-\d)\b")
_RE_CVE = re.compile(r"\b(CVE-\d{4}-\d{4,7})\b", re.IGNORECASE)
_RE_IDENT = re.compile(r"\b([a-z][a-z0-9]*(?:_[a-z0-9]+){2,})\b")
_ISSUE_DENY = {"SHA", "AES", "MD5", "UTF", "ISO", "RFC", "HTTP",
               "COVID", "HTTPS", "UTF8", "ASCII"}


def chunk_text(text: str) -> list[str]:
    """Deterministic fixed windows with overlap, preferring paragraph
    boundaries. Pure: same input -> same chunks (the vector lane
    relies on this to avoid shipping chunk text through the queue)."""
    if len(text) <= CHUNK_CHARS:
        return [text]
    chunks, start = [], 0
    while start < len(text):
        end = min(start + CHUNK_CHARS, len(text))
        window = text[start:end]
        for sep in ("\n\n", "\n", ". "):
            cut = window.rfind(sep)
            if cut > CHUNK_CHARS // 2:
                end = start + cut + len(sep)
                break
        chunks.append(text[start:end].strip())
        if end >= len(text):
            break
        start = max(end - CHUNK_OVERLAP, start + 1)
    return [c for c in chunks if c]


def read_doc(path: str) -> tuple[str, dict]:
    with open(path, errors="strict") as fh:
        doc = json.load(fh)
    text = doc.get("content") or doc.get("text") or ""
    if not isinstance(text, str):
        raise ValueError("non-string content")
    text = text.strip()
    if not text:
        raise ValueError("empty content")
    return text, doc


def extract_entities(text: str, cap: int = 100) -> list[dict]:
    """Deterministic, conservative CPU extraction. Entities dedupe by
    (kind, value); values capped for graph sanity."""
    seen: dict[tuple[str, str], dict] = {}
    for match in _RE_URL.finditer(text):
        # F3: trim sentence punctuation, canonicalize
        value = match.group(0).rstrip(".,;:!?")[:512]
        value = value.split("#", 1)[0]  # drop fragment
        seen[("url", value)] = {"kind": "url", "value": value}
    if "@" in text:  # F1: skip the pass when impossible
        for match in _RE_EMAIL.finditer(text):
            value = match.group(0).lower()[:256]
            if value.startswith("git@"):
                continue  # F5: SSH remotes are not emails
            seen[("email", value)] = {"kind": "email", "value": value}
    for match in _RE_CVE.finditer(text):
        value = match.group(0).upper()
        seen[("cve", value)] = {"kind": "cve", "value": value}
    for match in _RE_ISSUE.finditer(text):
        if match.group(1) in _ISSUE_DENY:
            continue  # F4: SHA-256, UTF-16 etc are not issue keys
        value = match.group(0)
        seen[("issue", value)] = {"kind": "issue", "value": value}
    for match in _RE_IDENT.finditer(text):
        value = match.group(1)[:128]
        seen[("ident", value)] = {"kind": "ident", "value": value}
    return list(seen.values())[:cap]


_EMBED_TIMEOUT = int(os.environ.get("ENSEMBLE_EMBED_TIMEOUT", "60"))
_EMBED_CIRCUIT = int(os.environ.get("ENSEMBLE_EMBED_CIRCUIT", "3"))
_embed_consecutive_failures = 0


def _embed_batch(texts: list[str]) -> list[list[float]]:
    """Embed with a short timeout, logged retries, and a circuit
    breaker: after _EMBED_CIRCUIT consecutive batch failures, raise a
    circuit-open error so the caller fails the claim and backs off
    instead of burning claim time on a wedged service."""
    global _embed_consecutive_failures
    import urllib.request
    if _embed_consecutive_failures >= _EMBED_CIRCUIT:
        raise RuntimeError(
            f"embed circuit open after "
            f"{_embed_consecutive_failures} consecutive failures")
    body = json.dumps({"texts": texts}).encode()
    for attempt in range(4):
        req = urllib.request.Request(
            EMBED_URL + "/embeddings", data=body, method="POST",
            headers={"content-type": "application/json"})
        t0 = time.perf_counter()
        try:
            with urllib.request.urlopen(req,
                                        timeout=_EMBED_TIMEOUT) as r:
                d = json.loads(r.read())
            if not d.get("ok"):
                raise RuntimeError(d.get("error"))
            _embed_consecutive_failures = 0
            return d["embeddings"]
        except Exception as exc:
            _embed_consecutive_failures += 1
            print(f"    embed fail #{attempt + 1} after "
                  f"{time.perf_counter() - t0:.0f}s: "
                  f"{str(exc)[:80]} (circuit "
                  f"{_embed_consecutive_failures}/"
                  f"{_EMBED_CIRCUIT})", flush=True)
            if attempt == 3:
                raise
            time.sleep(15 * (attempt + 1))  # long backoff


def embed(texts: list[str]) -> list[list[float]]:
    out = []
    for start in range(0, len(texts), 32):
        out.extend(_embed_batch(texts[start:start + 32]))
    return out


def _install_signal_logging(worker_id: str) -> None:
    import faulthandler
    import signal
    log_path = os.path.expanduser(
        f"~/.FlossWare/logs/ensemble-worker-{worker_id}.fault")
    faulthandler.enable(file=open(log_path, "a"))
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(
            sig, lambda s, f: (
                print(f"worker {worker_id}: received signal {s}",
                      flush=True), sys.exit(128 + s)))


def _loop(lane: str, worker_id: str, process) -> None:
    _install_signal_logging(worker_id)
    print(f"worker {worker_id}: heartbeat "
          f"{int(time.time())}", flush=True)
    queue = RedisQueueStore(_redis_client(QUEUE_URL),
                            namespace="ensemble")
    print(f"worker {worker_id}: consuming lane {lane!r}", flush=True)
    done = failed = 0
    idle = 0
    while True:
        claimed = queue.claim(lane=lane, limit=CLAIM_LIMIT,
                              claim_timeout_seconds=1800)
        if not claimed:
            idle += 1
            if idle >= 240:
                print(f"worker {worker_id}: idle exit; lane stats: "
                      f"{queue.stats(lane=lane)}", flush=True)
                break
            time.sleep(5 if idle < 12 else 30)
            continue
        idle = 0
        succeeded, failure_ids = [], []
        for c in claimed:
            try:
                process(c["payload"], queue)
                succeeded.append(c["id"])
                done += 1
            except Exception as exc:
                print(f"  {worker_id} item fail "
                      f"{str(c['payload'].get('path', ''))[-40:]}: "
                      f"{str(exc)[:100]}", flush=True)
                failed += 1
                failure_ids.append(c["id"])
        # F4: guard the post-loop queue calls with retry; on
        # persistent failure the claims expire and re-run (at-least-
        # once; every write is an idempotent upsert)
        for attempt in range(4):
            try:
                if succeeded:
                    queue.complete(
                        succeeded,
                        claim_token=claimed[0]["claim_token"],
                        result={"done": len(succeeded)})
                break
            except Exception as exc:
                if attempt == 3:
                    print(f"  {worker_id}: complete failed after "
                          f"retries ({exc}); claims expire+re-run",
                          flush=True)
                else:
                    time.sleep(5 * (attempt + 1))
        for attempt in range(4):
            try:
                if failure_ids:
                    queue.fail(
                        failure_ids,
                        claim_token=claimed[0]["claim_token"],
                        reason="lane processing failure")
                break
            except Exception as exc:
                if attempt == 3:
                    print(f"  {worker_id}: fail op failed after "
                          f"retries ({exc})", flush=True)
                else:
                    time.sleep(5 * (attempt + 1))
        print(f"  {worker_id}: batch {len(succeeded)} done "
              f"({done} total, {failed} failed)", flush=True)


def content_worker(worker_id: str) -> None:
    """OpenSearch + coverage + fan-out ONLY — the graph lane owns ALL
    Neo4j writes (single writer per store)."""
    lexical = OpenSearchLexicalStore(f"http://{VM}:9200")
    master = SqliteUrlMaster(MASTER_DB)

    def process(p: dict, queue: RedisQueueStore) -> None:
        text, doc = read_doc(p["path"])
        chunks = chunk_text(text)
        if len(chunks) > MAX_CHUNKS_PER_DOC:
            raise ValueError(
                f"document exceeds {MAX_CHUNKS_PER_DOC} chunks")
        sid = p["source_id"]
        lexical.upsert("knowledge_chunks", "default",
                       [{"id": f"{sid}#c{i}", "text": chunks[i],
                         "metadata": {"source_id": sid, "chunk": i}}
                        for i in range(len(chunks))])
        # F3 (review): fan-out BEFORE coverage — a lost fan-out is
        # unrecoverable, a duplicate one is merely wasteful (all
        # downstream writes are idempotent upserts)
        downstream = {"path": p["path"], "source_id": sid,
                      "title": p.get("title", ""),
                      "chunks": len(chunks)}
        queue.enqueue([downstream], lane="vector", priority=100)
        queue.enqueue([downstream], lane="graph", priority=100)
        master.record(sid, p["path"])

    _loop("content", worker_id, process)
    lexical.close()


def vector_worker(worker_id: str) -> None:
    vector = QdrantVectorStore(f"http://{VM}:6333")

    def process(p: dict, _queue: RedisQueueStore) -> None:
        text, _doc = read_doc(p["path"])
        chunks = chunk_text(text)  # deterministic: identical to content's
        if p.get("chunks") is not None \
                and len(chunks) != p["chunks"]:
            raise ValueError(
                f"chunk drift: content said {p['chunks']}, "
                f"vector re-derived {len(chunks)} (chunk params "
                f"changed between lanes?)")
        vectors = embed(chunks)
        if len(vectors) != len(chunks):
            raise ValueError("embed returned wrong vector count")
        sid = p["source_id"]
        vector.upsert("knowledge_chunks", EMBED_MODEL, DIMS,
                      [{"id": f"{sid}#c{i}", "vector": vectors[i],
                        "text": chunks[i][:1000],
                        "metadata": {"source_id": sid, "chunk": i,
                                     "title": p.get("title", ""),
                                     "chunk_params":
                                         f"{CHUNK_CHARS}/{CHUNK_OVERLAP}"}}
                       for i in range(len(chunks))])

    _loop("vector", worker_id, process)
    vector.close()


def graph_worker(worker_id: str) -> None:
    """Single writer for ALL Neo4j writes: document nodes, entity
    nodes, mention edges. One consumer per store (user, 2026-11-30)
    — no cross-writer lock contention is possible."""
    graph = Neo4jGraphStore(f"bolt://{VM}:7687", auth=None)

    def process(p: dict, _queue: RedisQueueStore) -> None:
        text, _doc = read_doc(p["path"])
        sid = p["source_id"]
        graph.add_nodes_batch(
            [{"type": "document",
              "properties": {"title": p.get("title", "")[:256]},
              "node_id": sid}])
        entities = extract_entities(text)
        if not entities:
            return
        nodes = [{"type": "entity",
                  "properties": {"kind": e["kind"], "value": e["value"],
                                 "extractor_version": EXTRACTOR_VERSION},
                  "node_id": f"{e['kind']}:{e['value']}"}
                 for e in entities]
        edges = [{"source": sid, "target": f"{e['kind']}:{e['value']}",
                  "type": "mentions",
                  "properties": {"extractor_version": EXTRACTOR_VERSION},
                  "edge_id": f"{sid}~{e['kind']}:{e['value']}"}
                 for e in entities]
        graph.add_nodes_batch(nodes)
        graph.add_edges_batch(edges)

    _loop("graph", worker_id, process)
    graph.close()


if __name__ == "__main__":
    if len(sys.argv) < 2 or sys.argv[1] not in (
            "content", "vector", "graph"):
        sys.exit("usage: ensemble-worker.py "
                 "content|vector|graph [worker_id]")
    lane = sys.argv[1]
    worker_id = sys.argv[2] if len(sys.argv) > 2 else lane[0] + "1"
    {"content": content_worker, "vector": vector_worker,
     "graph": graph_worker}[lane](worker_id)
