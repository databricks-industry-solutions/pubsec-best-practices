#!/usr/bin/env bash
# Promote a release between environments WITHOUT rebuilding: pull the exact
# bytes from the source Volume, verify the signature, publish the same bytes to
# the destination (immutable, manifest last, round-trip verified).
#   scripts/promote.sh <release_id> <target> /Volumes/<dev_catalog>/<schema>/packages /Volumes/<prod_catalog>/<schema>/packages
# Source and destination may be in different workspaces: set SRC_PROFILE/DST_PROFILE.
set -euo pipefail
cd "$(dirname "$0")/.."
RID=${1:?release_id}; TGT=${2:?target}; SRC_VOL=${3:?src volume}; DST_VOL=${4:?dst volume}
T=$(mktemp -d); trap 'rm -rf "$T"' EXIT
mkdir -p "$T/$RID"
DATABRICKS_CONFIG_PROFILE=${SRC_PROFILE:-${DATABRICKS_CONFIG_PROFILE:-}} \
  databricks fs cp -r "dbfs:$SRC_VOL/releases/$RID/$TGT" "$T/$RID/$TGT" >/dev/null
PROJECT_DIR=$(realpath "${PROJECT_DIR:-example-project}")
image=$(python3.12 -c 'import json,sys;print(json.load(open(sys.argv[1]))["targets"][0]["image"])' "$PROJECT_DIR/targets.json")
echo "verify source bytes"
docker run --rm --platform linux/amd64 --network none -v "$T/$RID/$TGT:/rel:ro" -v "$PWD/src/wheelhouse_checks:/checks:ro" --user "$(id -u):$(id -g)" "$image" \
  python3 /checks/verify_release.py /rel --pubkey /checks/release-signing.pub.pem --openssl
DATABRICKS_CONFIG_PROFILE=${DST_PROFILE:-${DATABRICKS_CONFIG_PROFILE:-}} bash scripts/publish.sh "$T/$RID/$TGT" "$DST_VOL"
