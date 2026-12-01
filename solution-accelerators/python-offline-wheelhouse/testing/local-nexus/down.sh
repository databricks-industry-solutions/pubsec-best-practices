#!/usr/bin/env bash
# Remove the local Nexus stand-in (containers, their data, the network) and the exported CA.
set -euo pipefail
cd "$(dirname "$0")"
NETWORK=${NETWORK:-wheelhouse-net}
docker rm -f -v "${TLS_CONTAINER:-wheelhouse-nexus-tls}" "${NEXUS_CONTAINER:-wheelhouse-nexus}" 2>/dev/null || true
docker network rm "$NETWORK" 2>/dev/null || true
rm -rf ca
echo "removed. (local-nexus/.env.local kept; delete it to regenerate credentials)"
