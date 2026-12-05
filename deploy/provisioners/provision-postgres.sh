#!/bin/bash
# provision-postgres.sh — persistence (postgres) realization provisioner.
# Trust auth inside the firewall (matches the fleet's no-cred posture).
set -euo pipefail

# F9 (review): refuse to replace a RUNNING container unless forced
names=$(sudo -n podman ps --format "{{.Names}}") || { echo "REFUSED: cannot list containers (podman/sudo failed)" >&2; exit 1; }
if grep -qx postgres <<<"$names" \
   && [ "${ENSEMBLE_PROVISION_FORCE:-0}" != "1" ]; then
  echo "REFUSED: postgres container is RUNNING; set ENSEMBLE_PROVISION_FORCE=1 to replace." >&2
  exit 1
fi

PORT="${ENSEMBLE_PG_PORT:-5432}"
VOLUME="${ENSEMBLE_PG_VOLUME:-pgdata}"
IMAGE="${ENSEMBLE_PG_IMAGE:-docker.io/library/postgres:17}"
AUTH="${ENSEMBLE_PG_AUTH:-trust}"

sudo -n podman run -d --replace --name postgres --restart always \
  -e "POSTGRES_HOST_AUTH_METHOD=${AUTH}" \
  -p "${PORT}:5432" -v "${VOLUME}:/var/lib/postgresql/data" \
  "${IMAGE}"

sleep 3
sudo -n podman exec postgres pg_isready -U postgres >/dev/null \
  || { echo "FAIL: postgres not ready" >&2; exit 1; }
echo "postgres provisioned: port=${PORT} auth=${AUTH} volume=${VOLUME}"
