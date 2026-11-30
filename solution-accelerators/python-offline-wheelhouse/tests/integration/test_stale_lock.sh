#!/usr/bin/env bash
# CI must never re-resolve. Edit pyproject.toml without re-locking and the
# build must FAIL at `uv lock --check` -- before anything is downloaded/published.
set -uo pipefail
cd "$(dirname "$0")/../.."
PROJECT_DIR=$(realpath "${PROJECT_DIR:-example-project}")
T=$(mktemp -d); trap 'rm -rf "$T"' EXIT
mkdir -p "$T/proj"; cp "$PROJECT_DIR"/{pyproject.toml,uv.lock,targets.json} "$T/proj/"
sed -i 's|^dependencies = \[|&\n    "six==1.16.0",|' "$T/proj/pyproject.toml"
out=$(OUT_DIR="$T/out" PROJECT_DIR="$T/proj" bash scripts/build_release.sh 2>&1); rc=$?
if [[ $rc -ne 0 ]] && grep -q "needs to be updated" <<<"$out" && [[ -z $(ls -A "$T/out" 2>/dev/null) ]]; then
  echo "PASS  stale lock fails the build at 'uv lock --check'; nothing built"
else echo "FAIL  stale lock (rc=$rc)"; echo "$out" | tail -5; exit 1; fi
