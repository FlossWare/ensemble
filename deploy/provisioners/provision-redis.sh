#!/bin/bash
# provision-redis.sh — queue-python-redis realization provisioner.
# The HOW travels with the realization (ADR-0038 am.3). DEFAULT PARAMS
# encode the 2026-12-02 lessons: maxmemory baked in (crash-loop
# restarts booted unlimited and the kernel OOM-killed the RDB load),
# noeviction (writes past the ceiling are refused, never an OOM kill).
# F9 (review): refuses to replace a RUNNING container unless
# ENSEMBLE_PROVISION_FORCE=1 — a 14gb RDB reload is an incident, not
# a default. F2 (review): reads the PREFIXED param names the factory
# plumbs.
set -euo pipefail

MAXMEMORY="${ENSEMBLE_REDIS_MAXMEMORY:-14gb}"
POLICY="${ENSEMBLE_REDIS_POLICY:-noeviction}"
PORT="${ENSEMBLE_REDIS_PORT:-6379}"
VOLUME="${ENSEMBLE_REDIS_VOLUME:-redisdata}"
IMAGE="${ENSEMBLE_REDIS_IMAGE:-docker.io/library/redis:7}"

# F9: refuse to replace a running container without force
if sudo -n podman ps --format '{{.Names}}' 2>/dev/null | grep -qx redis \
   && [ "${ENSEMBLE_PROVISION_FORCE:-0}" != "1" ]; then
  echo "REFUSED: redis container is RUNNING; replacing it forces a" >&2
  echo "${MAXMEMORY} RDB reload (the 2026-12-02 incident class)." >&2
  echo "Set ENSEMBLE_PROVISION_FORCE=1 (factory: --force) to proceed." >&2
  exit 1
fi

sudo -n podman run -d --replace --name redis --restart always \
  -p "${PORT}:6379" -v "${VOLUME}:/data" \
  "${IMAGE}" \
  redis-server --maxmemory "${MAXMEMORY}" --maxmemory-policy "${POLICY}"

# verify: container up AND BOTH the ceiling and policy applied
# (review noise table: checking policy alone lets an unlimited redis
# with the right policy pass)
sleep 2
GOT_POLICY=$(sudo -n podman exec redis redis-cli config get maxmemory-policy | tr -d '\r' | tail -1)
GOT_MEM=$(sudo -n podman exec redis redis-cli config get maxmemory | tr -d '\r' | tail -1)
[ "${GOT_POLICY}" = "${POLICY}" ] || { echo "FAIL: redis policy '${GOT_POLICY}' != '${POLICY}'" >&2; exit 1; }
[ "${GOT_MEM}" != "0" ] || { echo "FAIL: redis maxmemory is unlimited (0)" >&2; exit 1; }
echo "redis provisioned: maxmemory=${GOT_MEM} policy=${GOT_POLICY} port=${PORT}"
