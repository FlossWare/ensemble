#!/bin/bash
# ensemble-vm-stack.sh — install the data-services stack inside a fresh
# Fedora ensemble VM. Derived from ensemble-01's live container configs
# (podman inspect, 2026-12-02). Run as the VM's default user.
#
# Containers: redis:7, postgres:17, qdrant, neo4j:community, opensearch:2
# All restart=always, LAN-exposed, named volumes for persistence.
# No-cred auth inside the firewall (PG trust, Neo4j auth=none, OS
# security disabled) — matches the embedded session's ensemble-01.
set -euo pipefail

sudo -n dnf install -y -q podman git python3 2>/dev/null || sudo dnf install -y -q podman git python3

# redis (queue + caches). maxmemory is BAKED IN so a restart never comes
# up unlimited (2026-12-02: crash-loop restarts booted with maxmemory 0
# and the kernel OOM-killed the RDB load). noeviction = writes past the
# ceiling are refused, never an OOM kill. The guards timer on laptop-02
# remains as a belt-and-suspenders check.
sudo -n podman run -d --replace --name redis --restart always \
  -p 6379:6379 -v redisdata:/data \
  docker.io/library/redis:7 \
  redis-server --maxmemory 14gb --maxmemory-policy noeviction

# postgres (outcomes/coverage/knowledge; trust auth inside firewall)
sudo -n podman run -d --replace --name postgres --restart always \
  -e POSTGRES_HOST_AUTH_METHOD=trust \
  -p 5432:5432 -v pgdata:/var/lib/postgresql/data docker.io/library/postgres:17

# qdrant (vectors)
sudo -n podman run -d --replace --name qdrant --restart always \
  -p 6333:6333 -p 6334:6334 -v qdrantdata:/qdrant/storage \
  docker.io/qdrant/qdrant:1.15

# neo4j (entity graph; no auth inside firewall)
sudo -n podman run -d --replace --name neo4j --restart always \
  -e NEO4J_AUTH=none \
  -e NEO4J_server_memory_heap_max__size=1g \
  -e NEO4J_server_memory_pagecache_size=1g \
  -p 7474:7474 -p 7687:7687 -v neo4jdata:/data \
  docker.io/library/neo4j:community

# opensearch (lexical BM25; single-node, security off inside firewall)
sudo -n podman run -d --replace --name opensearch --restart always \
  -e discovery.type=single-node \
  -e DISABLE_INSTALL_DEMO_CONFIG=true \
  -e plugins.security.disabled=true \
  -e OPENSEARCH_JAVA_OPTS="-Xms2g -Xmx2g" \
  -p 9200:9200 -v osdata:/usr/share/opensearch/data \
  docker.io/opensearchproject/opensearch:2

systemctl enable --now podman-restart.service 2>/dev/null || true
echo "stack up (podman-restart enabled for reboot survival):"
sudo -n podman ps --format "{{.Names}} {{.Status}}"
