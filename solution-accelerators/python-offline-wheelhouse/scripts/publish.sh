#!/usr/bin/env bash
# Publish a built release to a UC Volume at an immutable, content-addressed path:
#   /Volumes/<catalog>/<schema>/<volume>/releases/<release_id>/<target>/
#
# * Never overwrites a published release (requirements.txt present = published).
# * requirements.txt is uploaded LAST. It's the file every job points at, so no
#   job can start installing from a half-uploaded release.
# * After upload, the release is copied back and checked with verify_release.py.
#
#   scripts/publish.sh out/<release_id>/<target> /Volumes/<catalog>/<schema>/packages
# Auth: standard Databricks CLI environment (OIDC/service principal in CI, or
# DATABRICKS_CONFIG_PROFILE locally).
set -euo pipefail
python3 -c "import sys; sys.exit(sys.version_info < (3, 11))" || { echo "needs python3 >= 3.11 on PATH (found $(python3 --version 2>&1))" >&2; exit 1; }
HERE=$(cd "$(dirname "$0")" && pwd)
SRC=$(realpath "${1:?release dir}"); VOL=${2:?volume path}
python3 "$HERE/../src/wheelhouse_checks/verify_release.py" "$SRC" >/dev/null
DEST="dbfs:$VOL/releases/$(basename "$(dirname "$SRC")")/$(basename "$SRC")"

if databricks fs ls "$DEST" 2>/dev/null | grep -qx requirements.txt; then
  echo "already published (immutable): ${DEST#dbfs:}" >&2
else
  echo "uploading -> ${DEST#dbfs:}" >&2
  databricks fs mkdir "$DEST/wheelhouse"
  for f in "$SRC"/wheelhouse/*.whl; do
    databricks fs cp --overwrite "$f" "$DEST/wheelhouse/$(basename "$f")" >/dev/null
  done
  databricks fs cp --overwrite "$SRC/sbom.cdx.json" "$DEST/sbom.cdx.json" >/dev/null
  databricks fs cp "$SRC/requirements.txt" "$DEST/requirements.txt" >/dev/null   # last
fi

echo "checking what is actually on the Volume" >&2
T=$(mktemp -d); trap 'rm -rf "$T"' EXIT
mkdir -p "$T/$(basename "$(dirname "$SRC")")"
databricks fs cp -r "$DEST" "$T/$(basename "$(dirname "$SRC")")/$(basename "$SRC")" >/dev/null
python3 "$HERE/../src/wheelhouse_checks/verify_release.py" "$T/$(basename "$(dirname "$SRC")")/$(basename "$SRC")" >&2
echo "${DEST#dbfs:}"
