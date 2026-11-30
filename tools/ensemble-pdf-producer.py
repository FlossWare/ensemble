#!/usr/bin/env python3
"""ensemble-pdf-producer: extract corpus PDFs into ingestable JSON docs.

Reads ~/.FlossWare/corpus/pdf-manifest.jsonl, runs pdftotext on each
verified PDF, writes {url, title, content} JSON under
~/.FlossWare/corpus/pdf-extracted/, and enqueues content-lane items
into the ensemble VM's Redis queue (priority: private first). An
extracted-sha ledger in the rebuild dir makes re-runs cheap; the
workers' url-master coverage handles the rest.

Usage: ensemble-pdf-producer.py
"""
from __future__ import annotations

import json
import os
import sqlite3
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, os.path.expanduser(
    "~/Development/github/FlossWare/silo-python-sqlite"))

import redis as redis_lib

from queue_redis.store import RedisQueueStore

QUEUE_URL = os.environ.get(
    "ENSEMBLE_QUEUE_URL",
    "redis://ensemble-01-laptop-02.flossware.com:6379/0")
PDF_MANIFEST = Path(os.environ.get(
    "ENSEMBLE_PDF_MANIFEST",
    os.path.expanduser("~/.FlossWare/corpus/pdf-manifest.jsonl")))
OUT_DIR = Path(os.environ.get(
    "ENSEMBLE_PDF_OUT",
    os.path.expanduser("~/.FlossWare/corpus/pdf-extracted")))
LEDGER = Path(os.environ.get(
    "ENSEMBLE_REBUILD_LEDGER",
    os.path.expanduser("~/.FlossWare/ledger/ensemble-rebuild")))
EXTRACTED_DB = LEDGER / "pdf-extracted.db"
LANE = "content"


def main() -> None:
    LEDGER.mkdir(parents=True, exist_ok=True)
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(EXTRACTED_DB))
    conn.execute("CREATE TABLE IF NOT EXISTS extracted "
                 "(sha256 TEXT PRIMARY KEY, path TEXT, chars INTEGER)")
    done = {r[0] for r in conn.execute("SELECT sha256 FROM extracted")}
    entries = [json.loads(ln) for ln in
               PDF_MANIFEST.read_text().splitlines() if ln.strip()]
    queue = RedisQueueStore(
        redis_lib.Redis.from_url(QUEUE_URL), namespace="ensemble")
    enqueued = extracted = empty = missing = 0
    for entry in entries:
        sha = entry.get("sha256")
        path = entry.get("path", "")
        if sha in done:
            continue
        if not entry.get("magic_ok") or not entry.get("hash_stable"):
            continue
        src = Path(path)
        if not src.is_file():
            missing += 1
            continue
        try:
            result = subprocess.run(
                ["pdftotext", "-q", str(src), "-"],
                capture_output=True, text=True, timeout=120)
            text = result.stdout.strip()
        except Exception:
            text = ""
        if not text:
            conn.execute("INSERT OR IGNORE INTO extracted VALUES (?,?,0)",
                         (sha, path))
            conn.commit()
            empty += 1
            continue
        out = OUT_DIR / f"{sha[:16]}.json"
        sid = f"file://{path}"
        out.write_text(json.dumps({
            "url": sid, "title": src.stem, "content": text},
            sort_keys=True))
        priority = 1 if "/private/" in path else 100
        queue.enqueue([{"path": str(out), "source_id": sid,
                        "title": src.stem[:300]}],
                      lane=LANE, priority=priority)
        conn.execute("INSERT OR IGNORE INTO extracted VALUES (?,?,?)",
                     (sha, path, len(text)))
        conn.commit()
        extracted += 1
        enqueued += 1
        if extracted % 500 == 0:
            print(f"  {extracted} extracted, {empty} empty, "
                  f"{missing} missing", flush=True)
    conn.close()
    print(f"PDF DONE: {enqueued} enqueued, {empty} empty-text, "
          f"{missing} missing, "
          f"{len(done)} previously done", flush=True)
    print(f"queue stats: {queue.stats(lane=LANE)}", flush=True)


if __name__ == "__main__":
    main()
