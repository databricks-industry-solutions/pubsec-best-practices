#!/usr/bin/env bash
# LOCAL TESTING ONLY: start a stand-in for a production Python mirror.
#   * Sonatype Nexus 3 CE (pypi proxy, read-only CI user, no anonymous access)
#   * Caddy in front of it serving TLS from a PRIVATE CA, reachable from other
#     containers on $NETWORK as https://nexus (pip refuses plain-HTTP indexes,
#     and agency mirrors usually sit behind an internal CA)
# Idempotent: re-running starts stopped containers and re-applies config.
#
# Nexus CE >= 3.77 returns 403 on every download until its EULA is accepted.
# This script never accepts it for you: review
# https://links.sonatype.com/products/nxrm/ce-eula, then run with ACCEPT_NEXUS_EULA=yes.
#
# Env: NETWORK (wheelhouse-net), NEXUS_PORT (8081, bound to 127.0.0.1 for the admin
#      API), UPSTREAM (https://pypi.org/), NEXUS_CONTAINER, TLS_CONTAINER.
set -euo pipefail
cd "$(dirname "$0")"
NETWORK=${NETWORK:-wheelhouse-net}
NEXUS_CONTAINER=${NEXUS_CONTAINER:-wheelhouse-nexus}
TLS_CONTAINER=${TLS_CONTAINER:-wheelhouse-nexus-tls}
NEXUS_PORT=${NEXUS_PORT:-8081}
# Versions this accelerator was tested with.
NEXUS_IMAGE=${NEXUS_IMAGE:-sonatype/nexus3@sha256:53ca1dc9580a3b616814694a28801bbf59c5e5423ad2d9b41e88cf93962c26b0}  # 3.98.3-01
CADDY_IMAGE=${CADDY_IMAGE:-caddy@sha256:4851e54a46b206517c574821bb5cc67f170d2156041e9fbc4c9193b45e84a75b}           # 2.x

ensure() {  # ensure <name> <docker run args...>: start if stopped, create if missing
  local name=$1; shift
  if [[ -n $(docker ps -aq -f "name=^${name}$") ]]; then
    if [[ -z $(docker ps -q -f "name=^${name}$") ]]; then docker start "$name" >/dev/null; echo "started $name"; fi
  else
    docker run -d --name "$name" "$@" >/dev/null && echo "created $name"
  fi
}

docker network inspect "$NETWORK" >/dev/null 2>&1 || docker network create "$NETWORK" >/dev/null
ensure "$NEXUS_CONTAINER" --network "$NETWORK" -p "127.0.0.1:${NEXUS_PORT}:8081" \
  -e INSTALL4J_ADD_VM_PARAMS="-Xms1g -Xmx2g -XX:MaxDirectMemorySize=2g" "$NEXUS_IMAGE"
ensure "$TLS_CONTAINER" --network "$NETWORK" --network-alias nexus \
  "$CADDY_IMAGE" caddy reverse-proxy --from https://nexus --to "${NEXUS_CONTAINER}:8081" --internal-certs

# Export the private root CA so build containers can trust https://nexus.
mkdir -p ca
until docker exec "$TLS_CONTAINER" test -f /data/caddy/pki/authorities/local/root.crt 2>/dev/null; do sleep 2; done
docker cp "$TLS_CONTAINER:/data/caddy/pki/authorities/local/root.crt" ca/root-ca.crt
chmod 644 ca/root-ca.crt

# Generated credentials, kept out of git.
if [[ ! -f .env.local ]]; then
  (umask 077; printf 'ADMIN_PASS=%s\nCI_PASS=%s\n' "$(openssl rand -hex 16)" "$(openssl rand -hex 16)" > .env.local)
  echo "generated local-nexus/.env.local"
fi
set -a; . ./.env.local; set +a

NEXUS=http://localhost:$NEXUS_PORT CONTAINER=$NEXUS_CONTAINER bash setup_nexus.sh

cat <<MSG

Local Nexus is up. For the build scripts:
  export NETWORK=$NETWORK UV_INDEX_NEXUS_USERNAME=ci-reader UV_INDEX_NEXUS_PASSWORD=\$(grep ^CI_PASS local-nexus/.env.local | cut -d= -f2)
  export AGENCY_CA_FILE=\$PWD/local-nexus/ca/root-ca.crt
MSG
