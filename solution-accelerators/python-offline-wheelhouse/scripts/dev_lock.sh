#!/usr/bin/env bash
# Developer step: (re)generate the project's uv.lock against Nexus, inside the
# same image the build uses, so the resolver sees the same index. Commit the result.
#   scripts/dev_lock.sh             # resolve
#   scripts/dev_lock.sh --upgrade   # extra args go to `uv lock`
# Env: PROJECT_DIR (default ./example-project), UV_INDEX_NEXUS_USERNAME/PASSWORD,
#      NETWORK, AGENCY_CA_FILE (optional).
set -euo pipefail
cd "$(dirname "$0")/.."
: "${UV_INDEX_NEXUS_USERNAME:?}" "${UV_INDEX_NEXUS_PASSWORD:?}"
PROJECT_DIR=$(realpath "${PROJECT_DIR:-example-project}")
image=$(python3.12 -c 'import json,sys;print(json.load(open(sys.argv[1]))["targets"][0]["image"])' "$PROJECT_DIR/targets.json")
ca_args=(); [[ -n ${AGENCY_CA_FILE:-} ]] && ca_args=(-v "$(realpath "$AGENCY_CA_FILE"):/run/agency-ca.pem:ro" -e AGENCY_CA_FILE=/run/agency-ca.pem)
docker run --rm --platform linux/amd64 ${NETWORK:+--network "$NETWORK"} \
  -v "$PWD:/work:ro" -v "$PROJECT_DIR:/project" -w /project "${ca_args[@]}" \
  -e UV_INDEX_NEXUS_USERNAME -e UV_INDEX_NEXUS_PASSWORD -e HOME=/tmp --user "$(id -u):$(id -g)" \
  "$image" bash -c '
    set -euo pipefail
    source /work/scripts/_index_env.sh
    python3 -m pip install -q --require-hashes -r /work/scripts/ci-tools.lock.txt --target /tmp/tools
    /tmp/tools/bin/uv lock "$@"' _ "$@"
