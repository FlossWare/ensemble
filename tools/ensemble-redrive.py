#!/usr/bin/env python3
"""Re-drive terminally-failed queue items back into their lane.

F4 (review): fail() marks state=failed in the item HASH (no failed
ZSET exists), so failed items must be found by scanning item hashes.
Run after any incident: ensemble-redrive.py [redis_url] [lane]
"""
import sys
import redis

url = sys.argv[1] if len(sys.argv) > 1 else \
    "redis://192.168.1.211:6379/0"
lane_filter = sys.argv[2] if len(sys.argv) > 2 else None
r = redis.Redis.from_url(url)
lanes = [l.decode() for l in r.smembers("q:ensemble:lanes")]
if lane_filter:
    lanes = [l for l in lanes if l == lane_filter]
lane_of = {}
total = 0
for lane in lanes:
    pipe = r.pipeline(transaction=False)
    for member in r.zrange(f"q:ensemble:pending:{lane}", 0, -1):
        lane_of[member] = lane
cursor = 0
moves = {}
while True:
    cursor, keys = r.scan(cursor=cursor, match="q:ensemble:item:*",
                          count=2000)
    pipe = r.pipeline(transaction=False)
    for key in keys:
        pipe.hmget(key, "state", "lane")
    for key, (state, lane_b) in zip(keys, pipe.execute()):
        if state != b"failed":
            continue
        lane = lane_b.decode() if lane_b else lane_of.get(key, None)
        if lane is None or (lane_filter and lane != lane_filter):
            continue
        qid = key.split(b":")[-1]
        score = 100 * 2**32 + int(qid)  # backlog priority
        moves.setdefault(lane, []).append((qid, score))
    if cursor == 0:
        break
for lane, items in moves.items():
    pipe = r.pipeline(transaction=False)
    for qid, score in items:
        pipe.hset(f"q:ensemble:item:{qid.decode()}", "state", "pending")
        pipe.zadd(f"q:ensemble:pending:{lane}", {qid: score})
    pipe.execute()
    print(f"{lane}: re-drove {len(items)} failed items")
    total += len(items)
print(f"total re-driven: {total}")
