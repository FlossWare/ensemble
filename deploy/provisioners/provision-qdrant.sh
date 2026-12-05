#!/bin/bash
# provision-qdrant.sh — vectors (qdrant) realization provisioner.
set -euo pipefail

VOLUME="${ENSEMBLE_QDRANT_VOLUME:-qdrantdata}"
IMAGE="${ENSEMBLE_QDRANT_IMAGE:-docker.io/qdrant/qdrant:1.15}"
# ports fixed by the vectordb contract client defaults
HTTP_PORT="${ENSEMBLE_QDRANT_HTTP_PORT:-6333}"
GRPC_PORT="${ENSEMBLE_QDRANT_GRPC_PORT:-6334}"

sudo -n podman run -d --replace --name qdrant --restart always \
  -p "${HTTP_PORT}:6333" -p "${GRPC_PORT}:6334" \
  -v "${VOLUME}:/qdrant/storage" \
  "${IMAGE}"

sleep 2
curl -fsS --max-time 5 "http://localhost:${HTTP_PORT}/collections" >/dev/null \
  || { echo "FAIL: qdrant not answering" >&2; exit 1; }
echo "qdrant provisioned: http=${HTTP_PORT} grpc=${GRPC_PORT}"
