#!/usr/bin/env python3
"""Push ingestion metrics to VictoriaMetrics' graphite listener (:2003)
every 30s: queue depths, store counts, worker liveness, embed health."""
import json
import os
import socket
import subprocess
import sys
import time
import urllib.request

sys.path.insert(0, os.path.expanduser(
    "~/Development/github/FlossWare/silo-python-sqlite"))
import redis as redis_lib
from queue_redis.store import RedisQueueStore

VM = "192.168.1.4"
LANES = ("content", "graph", "vector")


def graphite(lines):
    payload = ("\n".join(lines) + "\n").encode()
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    s.sendto(payload, (VM, 2003))
    s.close()


def vm_queue_stats():
    r = redis_lib.Redis.from_url(
        "redis://192.168.1.211:6379/0",
        socket_connect_timeout=10, socket_timeout=30)
    s = RedisQueueStore(r, namespace="ensemble")
    out = []
    for lane in LANES:
        st = s.stats(lane=lane).get(lane, {})
        for state in ("pending", "done", "failed"):
            v = st.get(state, 0)
            if v < 0:
                v = 0
            out.append(f"ensemble.queue.{lane}.{state} {v} {int(time.time())}")
    return out


def store_counts():
    out = []
    try:
        with urllib.request.urlopen(
            "http://192.168.1.211:9200/knowledge_chunks/_count",
                timeout=10) as r:
            n = json.loads(r.read())["count"]
        out.append(f"ensemble.stores.lexical_chunks {n} {int(time.time())}")
    except Exception:
        pass
    try:
        req = urllib.request.Request(
            "http://192.168.1.211:6333/collections/knowledge_chunks")
        with urllib.request.urlopen(req, timeout=10) as r:
            n = json.loads(r.read())["result"]["points_count"]
        out.append(f"ensemble.stores.vectors {n} {int(time.time())}")
    except Exception:
        pass
    return out


def worker_liveness():
    out = []
    for spec in ("content c1", "content c2", "content c3", "content c4",
                 "content c5", "content c6", "graph g1",
                 "vector v1", "vector v2"):
        alive = subprocess.run(
            ["pgrep", "-f", f"ensemble-worker.py {spec}"],
            capture_output=True).returncode == 0
        lane, wid = spec.split()
        out.append(
            f"ensemble.workers.{lane}.{wid} {1 if alive else 0} "
            f"{int(time.time())}")
    return out


def embed_health():
    try:
        body = json.dumps({"texts": ["health"]}).encode()
        req = urllib.request.Request(
            "http://127.0.0.1:8770/embeddings", data=body,
            method="POST",
            headers={"content-type": "application/json"})
        t0 = time.perf_counter()
        with urllib.request.urlopen(req, timeout=15) as r:
            ok = json.loads(r.read()).get("ok", False)
        dt = (time.perf_counter() - t0) * 1000
        return [f"ensemble.embed.healthy {1 if ok else 0} {int(time.time())}",
                f"ensemble.embed.latency_ms {dt:.0f} {int(time.time())}"]
    except Exception:
        return [f"ensemble.embed.healthy 0 {int(time.time())}"]


def claude_metrics():
    """CE/Claude-session side: review ledger, memory service,
    decisions ledger, active Claude sessions."""
    import glob
    out = []
    # review + decision ledgers (count lines)
    for name, path in (
            ("reviews",
             "~/.FlossWare/ledger/reviews/reviews.jsonl"),
            ("decisions",
             "~/.FlossWare/ledger/decisions/decisions.jsonl")):
        p = os.path.expanduser(path)
        if os.path.exists(p):
            try:
                n = sum(1 for _ in open(p))
                out.append(f"ensemble.claude.{name}_total {n} "
                           f"{int(time.time())}")
            except Exception:
                pass
    # memory service health
    try:
        with urllib.request.urlopen(
                "http://127.0.0.1:8767/health", timeout=5) as r:
            ok = json.loads(r.read()).get("ok", False)
        out.append(f"ensemble.claude.memory_healthy "
                   f"{1 if ok else 0} {int(time.time())}")
    except Exception:
        out.append(f"ensemble.claude.memory_healthy 0 "
                   f"{int(time.time())}")
    # memory records (jsonl line counts in the memory store)
    total = 0
    for f in glob.glob(os.path.expanduser(
            "~/.FlossWare/poc-claude-ensemble/state/memory/*.jsonl")):
        try:
            total += sum(1 for _ in open(f))
        except Exception:
            pass
    out.append(f"ensemble.claude.memory_records {total} "
               f"{int(time.time())}")
    # thompson outcomes
    td = os.path.expanduser(
        "~/.FlossWare/poc-claude-ensemble/state/learning")
    if os.path.isdir(td):
        n = len(glob.glob(os.path.join(td, "**", "*.json"),
                          recursive=True))
        out.append(f"ensemble.claude.thompson_outcomes {n} "
                   f"{int(time.time())}")
    # active claude sessions (cc processes)
    n = subprocess.run(
        ["pgrep", "-c", "-f", "claude"],
        capture_output=True, text=True).stdout.strip() or "0"
    out.append(f"ensemble.claude.sessions {n} {int(time.time())}")
    return out


def main():
    print("ensemble stats exporter -> VM :2003", flush=True)
    while True:
        try:
            lines = (vm_queue_stats() + store_counts()
                     + worker_liveness() + embed_health()
                     + claude_metrics())
            graphite(lines)
        except Exception as exc:
            print(f"export cycle failed: {exc}", flush=True)
        time.sleep(30)


if __name__ == "__main__":
    main()
