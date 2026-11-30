#!/usr/bin/env python3
"""ensemble-producer: corpus feed into the ensemble VM's Redis queue.

The #72 rebuild producer — the enqueue half of the (wound-down)
ensemble-ingest-runner, re-pointed at the remote queue:
  corpus (laptop-02, stays local)
    -> walk manifest (priority: private/redhat first)
    -> coverage skip-check vs BOTH preserved campaign url-masters
       (~216K ingested URIs; re-enqueue resumes where coverage says)
    -> path-only payloads {path, source_id, title}  (NEVER inline
       content — inline payloads grew the old queue to 24.7GB)
    -> Redis on ensemble-01-laptop-02 (direct store call, no HTTP hop)

Usage:
  ensemble-producer.py enqueue <corpus_root[,corpus_root...]> [exclude_file]

State (manifest + cursor) lives in ENSEMBLE_PRODUCER_LEDGER
(default ~/.FlossWare/ledger/ensemble-rebuild/). The old campaign
ledger dirs are read-only for coverage and never written.
"""
from __future__ import annotations

import hashlib
import json
import os
import sys
from pathlib import Path

sys.path.insert(0, os.path.expanduser(
    "~/Development/github/FlossWare/silo-python-sqlite"))

import redis as redis_lib

from queue_redis.store import RedisQueueStore
from silo_sqlite.url_master import SqliteUrlMaster

QUEUE_URL = os.environ.get(
    "ENSEMBLE_QUEUE_URL",
    "redis://ensemble-01-laptop-02.flossware.com:6379/0")
LANE = "content"
LEDGER = Path(os.environ.get(
    "ENSEMBLE_PRODUCER_LEDGER",
    os.path.expanduser("~/.FlossWare/ledger/ensemble-rebuild")))
MANIFEST = LEDGER / "manifest.txt"
ROOT_FILE = LEDGER / "manifest-root.txt"
CURSOR_FILE = LEDGER / "cursor.json"
# F-A (review): ONLY the rebuild's own master counts. The old
# campaigns' stores were DELETED (45GB, wound down 2026-11-29) — their
# coverage means "processed by the old stack," not "present in the new
# stores," so trusting it would silently skip ~216K docs that need
# full re-ingestion. Lane healing for content-done/vector-failed docs
# is a queue-state concern (failed items are terminal after 3
# attempts and visible in stats), not producer coverage.
COVERAGE_MASTERS = [
    os.path.expanduser("~/.FlossWare/ledger/ensemble-rebuild/"
                       "url-master.db"),
]
URL_FIRST = LEDGER / "url-first.db"


def _atomic_write(path: Path, text: str) -> None:
    import uuid as _uuid
    tmp = path.with_suffix(f".{_uuid.uuid4().hex[:8]}.tmp")
    with open(tmp, "w") as fh:
        fh.write(text)
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp, path)


def _load_cursor() -> int:
    if CURSOR_FILE.exists():
        return json.loads(CURSOR_FILE.read_text()).get("cursor", 0)
    return 0


def _save_cursor(cursor: int) -> None:
    _atomic_write(CURSOR_FILE, json.dumps({"cursor": cursor}))


def cmd_enqueue(root_str: str, exclude_file: str | None = None) -> None:
    roots = [Path(part).expanduser() for part in root_str.split(",")]
    for root in roots:
        if not root.is_dir():
            sys.exit(f"not a directory: {root}")
    excluded = set()
    if exclude_file:
        excluded = {ln.strip() for ln in
                    Path(exclude_file).read_text().splitlines()
                    if ln.strip()}

    LEDGER.mkdir(parents=True, exist_ok=True)
    root_key = (f"{','.join(str(r) for r in roots)}|excluded:"
                f"{len(excluded)}:"
                f"{hashlib.md5('|'.join(sorted(excluded)).encode()).hexdigest()[:8]}")
    if MANIFEST.exists() and (not ROOT_FILE.exists()
                              or ROOT_FILE.read_text() != root_key):
        sys.exit(f"manifest exists but was built for a different root/"
                 f"exclusion set; clear {LEDGER} first")
    if not MANIFEST.exists():
        print("building manifest + url-first sidecar...", flush=True)
        import sqlite3
        files, seen = [], set()
        for root in roots:
            for source_dir in sorted(root.iterdir()):
                if not source_dir.is_dir() \
                        or source_dir.name in excluded:
                    continue
                for found in sorted(source_dir.rglob("*.json")):
                    if found.is_file() and str(found) not in seen:
                        seen.add(str(found))
                        files.append(str(found))
        # F3: url -> FIRST path in manifest order, built at manifest
        # time so duplicate-URL qualification is a pure function of
        # the manifest, never of run history or cursor position
        conn = sqlite3.connect(str(URL_FIRST))
        conn.execute("CREATE TABLE IF NOT EXISTS url_first "
                     "(url TEXT PRIMARY KEY, path TEXT NOT NULL)")
        for f in files:
            try:
                j = json.loads(Path(f).read_text(errors="strict"))
                url = j.get("url") if isinstance(j, dict) else None
                if isinstance(url, str) and url:
                    conn.execute(
                        "INSERT OR IGNORE INTO url_first VALUES (?,?)",
                        (url, f))
            except Exception:
                continue
        conn.commit()
        conn.close()
        os.replace(tmp_db, URL_FIRST)
        _atomic_write(MANIFEST, "\n".join(files))
        _atomic_write(ROOT_FILE, root_key)
        # F7: a rebuilt manifest invalidates any old cursor
        _save_cursor(0)
        print(f"manifest: {len(files)} files", flush=True)
    files = MANIFEST.read_text().splitlines()
    import sqlite3
    if not URL_FIRST.exists():
        sys.exit("manifest exists but url-first sidecar is missing; "
                 "clear the ledger to rebuild both")
    _url_first = sqlite3.connect(str(URL_FIRST))
    _n = _url_first.execute("SELECT COUNT(*) FROM url_first"
                            ).fetchone()[0]
    if _n == 0:
        _url_first.close()
        sys.exit("url-first sidecar is empty; clear the ledger to "
                 "rebuild both")

    def first_path_for(url: str) -> str | None:
        row = _url_first.execute(
            "SELECT path FROM url_first WHERE url = ?", (url,)).fetchone()
        return row[0] if row else None

    masters = [SqliteUrlMaster(p) for p in COVERAGE_MASTERS
               if os.path.exists(p)]
    covered = [m for m in masters]
    print(f"coverage masters: {len(covered)} "
          f"({', '.join(os.path.basename(os.path.dirname(p)) for p in COVERAGE_MASTERS)})",
          flush=True)

    def is_covered(source_id: str) -> bool:
        return any(m.is_covered(source_id) for m in covered)

    store = RedisQueueStore(
        redis_lib.Redis.from_url(QUEUE_URL),
        namespace="ensemble")
    cursor = _load_cursor()
    enqueued = already = skipped = qualified = 0

    def _priority(path: str) -> int:
        return 10 if "/private/redhat/" in path else 100

    while cursor < len(files):
        chunk = files[cursor:cursor + 1000]
        items = []
        for f in chunk:
            try:
                j = json.loads(Path(f).read_text(errors="strict"))
                if not isinstance(j, dict):
                    raise ValueError("not an object")
            except Exception:
                skipped += 1
                continue
            text = j.get("content") or j.get("text") or ""
            if not isinstance(text, str):  # bools/numbers crash .strip()
                skipped += 1
                continue
            text = text.strip()
            if not text:
                skipped += 1
                continue
            url = j.get("url")
            if not isinstance(url, str) or not url:
                url = f"file://{f}"
            source_id = url
            first = first_path_for(source_id) if \
                source_id.startswith("http") else None
            if first is not None and first != f:
                # not the first path for this URL -> stable qualifier
                source_id += "#" + hashlib.md5(
                    f.encode()).hexdigest()[:8]
                qualified += 1
            if is_covered(source_id):
                already += 1
                continue
            title = j.get("title")
            if not isinstance(title, str) or not title:
                title = Path(f).stem
            items.append({"path": f, "source_id": source_id,
                          "title": title[:300]})
        by_priority: dict[int, list] = {}
        for item in items:
            by_priority.setdefault(_priority(item["path"]),
                                   []).append(item)
        for priority, group in sorted(by_priority.items()):
            store.enqueue(group, lane=LANE, priority=priority)
            enqueued += len(group)
        cursor += len(chunk)
        _save_cursor(cursor)
        if cursor % 20000 < 1000:
            print(f"  {cursor}/{len(files)} walked, {enqueued} enqueued, "
                  f"{already} covered, {skipped} skipped", flush=True)
    _save_cursor(cursor)
    print(f"ENQUEUE DONE: {enqueued} enqueued, {already} already "
          f"covered, {skipped} skipped, {qualified} qualified dupes",
          flush=True)
    try:
        _url_first.close()
    finally:
        stats = store.stats(lane=LANE)
    print(f"queue stats: {stats}", flush=True)


if __name__ == "__main__":
    if len(sys.argv) < 3 or sys.argv[1] != "enqueue":
        sys.exit("usage: ensemble-producer.py enqueue "
                 "<corpus_root[,corpus_root...]> [exclude_file]")
    cmd_enqueue(*sys.argv[2:])
