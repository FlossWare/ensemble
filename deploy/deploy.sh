#!/bin/bash
# deploy.sh — push the gateway + family repos to a fresh ensemble VM.
# One-time (or re-runs) after create-ensemble-vm.sh's first boot.
# Usage: bash deploy.sh <vm-name-or-ip>
set -euo pipefail

TARGET="${1:?usage: deploy.sh <vm-name-or-ip>}"
FW=~/Development/github/FlossWare
SCRIPT_DIR=$(cd "$(dirname "$0")" && pwd)

ssh "fedora@$TARGET" 'mkdir -p ~/ensemble-rebuild ~/repos'
# family repos the gateway imports (PYTHONPATH in gateway-start.sh)
for repo in queue-python queue-python-redis lexicalsearch-python \
            lexicalsearch-python-opensearch vectordb-python \
            vectordb-python-qdrant graphdb-python graphdb-python-neo4j; do
  rsync -a --delete --exclude .git --exclude __pycache__ \
    "$FW/$repo/" "fedora@$TARGET:repos/$repo/"
done
# gateway + start/restart scripts
rsync -a "$SCRIPT_DIR/ensemble-gateway.py" \
        "$SCRIPT_DIR/gateway-start.sh" \
        "$SCRIPT_DIR/restart-gw.sh" \
        "fedora@$TARGET:ensemble-rebuild/"
# gateway env (token + endpoints) — generated on first run if absent
ssh "fedora@$TARGET" 'test -f /tmp/gw.env || cat > /tmp/gw.env <<ENV
ENSEMBLE_VM_HOST=$(hostname -I | awk "{print \$1}")
ENSEMBLE_EMBED_URL=http://192.168.1.21:8771
ENSEMBLE_QUEUE_URL=redis://$(hostname -I | awk "{print \$1}"):6379/0
ENSEMBLE_GATEWAY_TOKEN=$(head -c 24 /dev/urandom | base64 | tr -d "/+=")
ENV
chmod 600 /tmp/gw.env; echo "gw.env created (token: new)"'
# install + start the gateway as a systemd USER service (auto-start!)
ssh "fedora@$TARGET" 'mkdir -p ~/.config/systemd/user && cat > ~/.config/systemd/user/ensemble-gateway.service <<UNIT
[Unit]
Description=Ensemble gateway
After=network-online.target

[Service]
EnvironmentFile=/tmp/gw.env
ExecStart=/bin/bash $HOME/ensemble-rebuild/gateway-start.sh
Restart=always
RestartSec=5

[Install]
WantedBy=default.target
UNIT
systemctl --user daemon-reload && systemctl --user enable --now ensemble-gateway.service'
echo "gateway deployed + auto-starting on $TARGET:"
ssh "fedora@$TARGET" 'systemctl --user is-active ensemble-gateway.service; hostname -I | awk "{print \$1}":8080/health'
