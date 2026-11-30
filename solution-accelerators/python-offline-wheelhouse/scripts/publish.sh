#!/usr/bin/env bash
# Publish a built release to a UC Volume at an immutable, content-addressed path:
#   /Volumes/<catalog>/<schema>/<volume>/releases/<release_id>/<target>/
#
# * Never overwrites a committed release (manifest.json present = committed).
# * manifest.json is uploaded LAST: a reader that finds it knows every other
#   file is already in place, so there is no half-updated state to install from.
# * After upload, the release is pulled back and verified against the signature.
#
#   scripts/publish.sh out/<release_id>/<target> /Volumes/cat/schema/packages
# Auth: standard Databricks CLI env (DATABRICKS_HOST + OIDC/SP in CI, or
# DATABRICKS_CONFIG_PROFILE locally).
set -euo pipefail
cd "$(dirname "$0")/.."
SRC=$(realpath "${1:?release dir}"); VOL=${2:?volume path}
RID=$(python3.12 -c 'import json,sys;print(json.load(open(sys.argv[1]))["release_id"])' "$SRC/manifest.json")
TGT=$(basename "$SRC")
DEST="dbfs:$VOL/releases/$RID/$TGT"

if databricks fs ls "$DEST" 2>/dev/null | grep -qx manifest.json; then
  echo "already published (immutable): $DEST"
else
  echo "uploading payload -> $DEST"
  databricks fs mkdir "$DEST/wheelhouse"
  for f in "$SRC"/wheelhouse/*.whl; do databricks fs cp --overwrite "$f" "$DEST/wheelhouse/$(basename "$f")" >/dev/null; done
  for f in requirements.txt sbom.cdx.json manifest.sig; do databricks fs cp --overwrite "$SRC/$f" "$DEST/$f" >/dev/null; done
  echo "committing (manifest.json last)"
  databricks fs cp "$SRC/manifest.json" "$DEST/manifest.json" >/dev/null
fi

echo "round-trip verify of what is actually on the Volume"
T=$(mktemp -d); trap 'rm -rf "$T"' EXIT
databricks fs cp -r "$DEST" "$T/rel" >/dev/null
PROJECT_DIR=$(realpath "${PROJECT_DIR:-example-project}")
image=$(python3.12 -c 'import json,sys;print(json.load(open(sys.argv[1]))["targets"][0]["image"])' "$PROJECT_DIR/targets.json")
docker run --rm --platform linux/amd64 --network none -v "$T/rel:/rel:ro" -v "$PWD/src/wheelhouse_checks:/checks:ro" --user "$(id -u):$(id -g)" "$image" \
  python3 /checks/verify_release.py /rel --pubkey /checks/release-signing.pub.pem --openssl
echo "RELEASE_DIR=${DEST#dbfs:}"
