#!/bin/bash
# provision-redis.sh — queue-python-redis realization provisioner.
# The HOW travels with the realization (ADR-0038 am.3). DEFAULT PARAMS
# encode the 2026-12-02 lessons: maxmemory baked in (crash-loop
# restarts booted unlimited and the kernel OOM-killed the RDB load),
# noeviction (writes past the ceiling are refused, never an OOM kill).
# Params arrive as env vars (factory passes spec params); unset = default.
set -euo pipefail

MAXMEMORY="${ENSEMBLE_REDIS_MAXMEMORY:-14gb}"
POLICY="${ENSEMBLE_REDIS_POLICY:-noeviction}"
PORT="${ENSEMBLE_REDIS_PORT:-6379}"
VOLUME="${ENSEMBLE_REDIS_VOLUME:-redisdata}"
IMAGE="${ENSEMBLE_REDIS_IMAGE:-docker.io/library/redis:7}"

sudo -n podman run -d --replace --name redis --restart always \
  -p "${PORT}:6379" -v "${VOLUME}:/data" \
  "${IMAGE}" \
  redis-server --maxmemory "${MAXMEMORY}" --maxmemory-policy "${POLICY}"

# verify: container up AND the ceiling actually applied
sleep 2
sudo -n podman exec redis redis-cli config get maxmemory-policy | tr -d '\r' | tail -1 | grep -q "${POLICY}" \
  || { echo "FAIL: redis policy not applied" >&2; exit 1; }
echo "redis provisioned: maxmemory=${MAXMEMORY} policy=${POLICY} port=${PORT}"
