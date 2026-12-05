#!/bin/bash
# provision-opensearch.sh — lexical (opensearch) realization provisioner.
# Single-node, security off inside the firewall, 2g heap.
set -euo pipefail

VOLUME="${ENSEMBLE_OS_VOLUME:-osdata}"
IMAGE="${ENSEMBLE_OS_IMAGE:-docker.io/opensearchproject/opensearch:2}"
JAVA_OPTS="${ENSEMBLE_OS_JAVA_OPTS:--Xms2g -Xmx2g}"
PORT="${ENSEMBLE_OS_PORT:-9200}"

sudo -n podman run -d --replace --name opensearch --restart always \
  -e discovery.type=single-node \
  -e DISABLE_INSTALL_DEMO_CONFIG=true \
  -e plugins.security.disabled=true \
  -e "OPENSEARCH_JAVA_OPTS=${JAVA_OPTS}" \
  -p "${PORT}:9200" -v "${VOLUME}:/usr/share/opensearch/data" \
  "${IMAGE}"

# verify: cluster reachable (may take ~30s on first boot)
for i in $(seq 1 15); do
  curl -fsS --max-time 5 "http://localhost:${PORT}" >/dev/null 2>&1 && break
  sleep 2
done
curl -fsS --max-time 5 "http://localhost:${PORT}" >/dev/null \
  || { echo "FAIL: opensearch not answering" >&2; exit 1; }
echo "opensearch provisioned: port=${PORT} java_opts=${JAVA_OPTS}"
