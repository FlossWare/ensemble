#!/bin/bash
# provision-neo4j.sh — graph (neo4j community) realization provisioner.
# No auth inside the firewall; 1g heap + 1g pagecache (VM-sized).
set -euo pipefail

# F9 (review): refuse to replace a RUNNING container unless forced
names=$(sudo -n podman ps --format "{{.Names}}") || { echo "REFUSED: cannot list containers (podman/sudo failed)" >&2; exit 1; }
if grep -qx neo4j <<<"$names" \
   && [ "${ENSEMBLE_PROVISION_FORCE:-0}" != "1" ]; then
  echo "REFUSED: neo4j container is RUNNING; set ENSEMBLE_PROVISION_FORCE=1 to replace." >&2
  exit 1
fi

VOLUME="${ENSEMBLE_NEO4J_VOLUME:-neo4jdata}"
IMAGE="${ENSEMBLE_NEO4J_IMAGE:-docker.io/library/neo4j:community}"
HEAP="${ENSEMBLE_NEO4J_HEAP:-1g}"
PAGECACHE="${ENSEMBLE_NEO4J_PAGECACHE:-1g}"

sudo -n podman run -d --replace --name neo4j --restart always \
  -e NEO4J_AUTH=none \
  -e "NEO4J_server_memory_heap_max__size=${HEAP}" \
  -e "NEO4J_server_memory_pagecache_size=${PAGECACHE}" \
  -p 7474:7474 -p 7687:7687 -v "${VOLUME}:/data" \
  "${IMAGE}"

sleep 5
for i in $(seq 1 20); do
  sudo -n podman exec neo4j cypher-shell -a neo4j://localhost:7687 \
    "RETURN 1" >/dev/null 2>&1 && break
  sleep 3
done
sudo -n podman exec neo4j cypher-shell -a neo4j://localhost:7687 \
  "RETURN 1" >/dev/null 2>&1 \
  || { echo "FAIL: neo4j not ready after 60s" >&2; exit 1; }
echo "neo4j provisioned: heap=${HEAP} pagecache=${PAGECACHE}"
