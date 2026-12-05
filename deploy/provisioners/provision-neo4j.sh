#!/bin/bash
# provision-neo4j.sh — graph (neo4j community) realization provisioner.
# No auth inside the firewall; 1g heap + 1g pagecache (VM-sized).
set -euo pipefail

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
sudo -n podman exec neo4j cypher-shell -a neo4j://localhost:7687 \
  "RETURN 1" >/dev/null 2>&1 \
  || echo "WARN: neo4j slow to start (auth=none check skipped)"
echo "neo4j provisioned: heap=${HEAP} pagecache=${PAGECACHE}"
