#!/usr/bin/env bash
# Build a signed release for every target in the project's targets.json, each
# inside its own target-matched container. Same entrypoint locally and in CI.
#   PROJECT_DIR  the dependency set to pin (default ./example-project)
#   NETWORK   docker network that can reach Nexus (local stand-in: wheelhouse-net)
#   OUT_DIR   where releases land (default ./out)
#   AGENCY_CA_FILE  optional root CA PEM for Nexus TLS
set -euo pipefail
cd "$(dirname "$0")/.."
: "${UV_INDEX_NEXUS_USERNAME:?}" "${UV_INDEX_NEXUS_PASSWORD:?}" "${SIGNING_KEY_FILE:?}"
OUT_DIR=$(realpath -m "${OUT_DIR:-out}"); mkdir -p "$OUT_DIR"
PROJECT_DIR=$(realpath "${PROJECT_DIR:-example-project}")
[[ -f src/wheelhouse_checks/release-signing.pub.pem ]] || { echo "missing public key: run scripts/gen_signing_key.sh" >&2; exit 1; }
GIT_SHA=${GIT_SHA:-$(git rev-parse HEAD 2>/dev/null || echo uncommitted)}
ca_args=(); [[ -n ${AGENCY_CA_FILE:-} ]] && ca_args=(-v "$(realpath "$AGENCY_CA_FILE"):/run/agency-ca.pem:ro" -e AGENCY_CA_FILE=/run/agency-ca.pem)

python3.12 -c 'import json,sys;[print(t["name"], t["image"]) for t in json.load(open(sys.argv[1]))["targets"]]' "$PROJECT_DIR/targets.json" |
while read -r name image; do
  docker pull -q --platform linux/amd64 "$image" >/dev/null
  ref=$(docker image inspect --format '{{index .RepoDigests 0}}' "$image")
  echo "### target $name  image $ref"
  docker run --rm --platform linux/amd64 ${NETWORK:+--network "$NETWORK"} \
    -v "$PWD:/work:ro" -v "$PROJECT_DIR:/project:ro" -v "$OUT_DIR:/out" -v "$(realpath "$SIGNING_KEY_FILE"):/run/signing.key:ro" "${ca_args[@]}" \
    -e TARGET="$name" -e GIT_SHA="$GIT_SHA" -e IMAGE_REF="$ref" -e SIGNING_KEY_FILE=/run/signing.key \
    -e UV_INDEX_NEXUS_USERNAME -e UV_INDEX_NEXUS_PASSWORD \
    --user "$(id -u):$(id -g)" -e HOME=/tmp \
    "$ref" bash /work/scripts/hydrate.sh
done
