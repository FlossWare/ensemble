#!/bin/bash
# standalone embed-wedge recovery: restart service + vector workers.
# Kept in a file so supervision never self-matches its own cmdline.
systemctl --user restart poc-claude-ensemble-embedding.service
sleep 15
for pid in $(pgrep -f "worker.py vector"); do kill "$pid" 2>/dev/null; done
sleep 2
cd /home/sfloess/.FlossWare/harvest
for i in 1 2; do
  nohup env ENSEMBLE_QUEUE_URL=redis://192.168.1.211:6379/0 \
    ENSEMBLE_VM_HOST=192.168.1.211 \
    ENSEMBLE_REBUILD_MASTER=$HOME/.FlossWare/ledger/ensemble-rebuild/url-master.db \
    python3 ensemble-worker.py vector v$i \
    > ~/.FlossWare/logs/ensemble-worker-v$i.log 2>&1 &
done
echo "recovery complete $(date +%H:%M:%S)"
