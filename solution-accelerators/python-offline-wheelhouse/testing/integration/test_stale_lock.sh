#!/usr/bin/env bash
# CI must never re-resolve. Edit pyproject.toml without re-locking and the
# build must FAIL at `uv export --locked`, before anything is downloaded or published.
# BUILD_HOST: command prefix that runs a command where Nexus is reachable
# (default: testing/local-nexus/run.sh; in CI, set it to empty).
set -uo pipefail
cd "$(dirname "$0")/../.."
PROJECT_DIR=$(realpath "${PROJECT_DIR:-example-project}")
T=$(mktemp -d); trap 'rm -rf "$T"' EXIT
mkdir -p "$T/proj"; cp "$PROJECT_DIR"/{pyproject.toml,uv.lock} "$T/proj/"
python3 - "$T/proj/pyproject.toml" <<'PY'  # portable: BSD and GNU sed -i differ
import pathlib, sys
p = pathlib.Path(sys.argv[1])
p.write_text(p.read_text().replace("dependencies = [", 'dependencies = [\n    "six==1.16.0",', 1))
PY
# Run the build the way CI would: on a host that can reach Nexus (locally, via run.sh).
mkdir -p tests/.tmp && W=$(mktemp -d tests/.tmp/stale.XXXXXX) && cp -r "$T/proj" "$W/proj"
out=$(${BUILD_HOST-bash testing/local-nexus/run.sh} python3 offline_wheelhouse.py build --project "$W/proj" --out "$W/out" 2>&1); rc=$?
built=$(ls -A "$W/out" 2>/dev/null); rm -rf "$W"
if [[ $rc -ne 0 ]] && grep -q "needs to be updated" <<<"$out" && [[ -z $built ]]; then
  echo "PASS  stale lock fails the build at 'uv export --locked'; nothing built"
else echo "FAIL  stale lock (rc=$rc)"; echo "$out" | tail -5; exit 1; fi
