#!/usr/bin/env bash
# Promote a release between environments WITHOUT rebuilding: copy the exact bytes
# from the source Volume, check them, publish them to the destination.
#   scripts/promote.sh <release_id> <target> /Volumes/<src_catalog>/<schema>/packages /Volumes/<dst_catalog>/<schema>/packages
# Different workspaces: set SRC_PROFILE and DST_PROFILE.
set -euo pipefail
python3 -c "import sys; sys.exit(sys.version_info < (3, 11))" || { echo "needs python3 >= 3.11 on PATH (found $(python3 --version 2>&1))" >&2; exit 1; }
HERE=$(cd "$(dirname "$0")" && pwd)
RID=${1:?release_id}; TGT=${2:?target}; SRC_VOL=${3:?source volume}; DST_VOL=${4:?destination volume}
T=$(mktemp -d); trap 'rm -rf "$T"' EXIT
mkdir -p "$T/$RID"
DATABRICKS_CONFIG_PROFILE=${SRC_PROFILE:-${DATABRICKS_CONFIG_PROFILE:-}} \
  databricks fs cp -r "dbfs:$SRC_VOL/releases/$RID/$TGT" "$T/$RID/$TGT" >/dev/null
python3 "$HERE/../src/wheelhouse_checks/verify_release.py" "$T/$RID/$TGT" >&2
DATABRICKS_CONFIG_PROFILE=${DST_PROFILE:-${DATABRICKS_CONFIG_PROFILE:-}} bash "$HERE/publish.sh" "$T/$RID/$TGT" "$DST_VOL"
