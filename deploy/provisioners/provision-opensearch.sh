#!/bin/bash
# provision-opensearch.sh — lexical (opensearch) realization provisioner.
# Single-node, security off inside the firewall, 2g heap.
set -euo pipefail

# F9 (review): refuse to replace a RUNNING container unless forced
names=$(sudo -n podman ps --format "{{.Names}}") || { echo "REFUSED: cannot list containers (podman/sudo failed)" >&2; exit 1; }
if grep -qx opensearch <<<"$names" \
   && [ "${ENSEMBLE_PROVISION_FORCE:-0}" != "1" ]; then
  echo "REFUSED: opensearch container is RUNNING; set ENSEMBLE_PROVISION_FORCE=1 to replace." >&2
  exit 1
fi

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

# verify: cluster reachable (JVM boot is slow on small boxes — up
# to 3 min on a 2-core VM with 1.5g heap)
for i in $(seq 1 60); do
  curl -fsS --max-time 5 "http://localhost:${PORT}" >/dev/null 2>&1 && break
  sleep 3
done
curl -fsS --max-time 5 "http://localhost:${PORT}" >/dev/null \
  || { echo "FAIL: opensearch not answering" >&2; exit 1; }
echo "opensearch provisioned: port=${PORT} java_opts=${JAVA_OPTS}"
