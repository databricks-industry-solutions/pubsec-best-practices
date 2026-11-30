#!/usr/bin/env bash
# Build one immutable, signed release (wheelhouse + runtime requirements +
# SBOM + manifest) for ONE target. Run this INSIDE a container whose Python
# minor version and arch match the target runtime: pip evaluates environment
# markers against the running interpreter, not --python-version.
#
# Inputs (env):
#   TARGET                   target name from the project's targets.json (e.g. py312)
#   UV_INDEX_NEXUS_USERNAME  Nexus read-only CI user
#   UV_INDEX_NEXUS_PASSWORD
#   SIGNING_KEY_FILE         ed25519 private key (PEM) used to sign manifest.json
#   AGENCY_CA_FILE           optional PEM root CA for Nexus TLS
#   GIT_SHA, IMAGE_REF       provenance, recorded in the manifest
# Mounts (read-only): tooling at /work, the project being pinned at /project
# (pyproject.toml, uv.lock, targets.json, optional import_smoke.py).
# Output goes to /out/<release_id>/<target>/.
set -euo pipefail

: "${TARGET:?}" "${UV_INDEX_NEXUS_USERNAME:?}" "${UV_INDEX_NEXUS_PASSWORD:?}" "${SIGNING_KEY_FILE:?}"
WORK=/work
PROJ=/project
B=$(mktemp -d)                      # scratch (never published)
export PIP_DISABLE_PIP_VERSION_CHECK=1 PIP_NO_INPUT=1 PIP_ROOT_USER_ACTION=ignore
log() { printf '\n== %s\n' "$*"; }

source "$WORK/scripts/_index_env.sh"   # Nexus-only index, creds, agency CA

log "bootstrap pinned uv from Nexus (hash-checked, no github.com)"
python3 -m pip install -q --require-hashes -r "$WORK/scripts/ci-tools.lock.txt" --target "$HOME/tools"
export PATH=$HOME/tools/bin:$PATH
uv --version

# uv needs a writable project dir; copy only what it needs.
cp "$PROJ/pyproject.toml" "$PROJ/uv.lock" "$B/"
cd "$B"

log "uv lock --check (CI never re-resolves; a stale lock fails the build)"
uv lock --check

RELEASE_ID=$(python3 "$WORK/scripts/release_id.py" "$PROJ" "$TARGET")
OUT=/out/$RELEASE_ID/$TARGET
if [[ -f $OUT/manifest.json ]]; then echo "release $RELEASE_ID/$TARGET already built"; exit 0; fi
mkdir -p "$OUT/wheelhouse"
echo "release_id=$RELEASE_ID"

log "export locked closure (hashes kept, project not emitted)"
uv export --frozen --no-dev --no-emit-project --format requirements.txt -o "$B/locked.txt" -q
uv export --frozen --no-dev --no-emit-project --format cyclonedx1.5    -o "$OUT/sbom.cdx.json" -q

log "download from Nexus, every artifact verified against uv.lock hashes"
python3 -m pip download -q --require-hashes -r "$B/locked.txt" -d "$B/dl"

log "wheels as-is; sdists built into wheels HERE (runtime has no index to fetch build backends)"
for f in "$B"/dl/*; do
  case "$f" in
    *.whl) cp "$f" "$OUT/wheelhouse/" ;;
    *.tar.gz|*.zip)
      echo "building wheel from sdist: $(basename "$f")"
      python3 -m pip wheel -q --no-deps -w "$OUT/wheelhouse" "$f" ;;
    *) echo "unexpected artifact $f" >&2; exit 1 ;;
  esac
done

ARCHES=$(python3 -c 'import json,sys;t=next(t for t in json.load(open("/project/targets.json"))["targets"] if t["name"]==sys.argv[1]);print(" ".join(a for a in t["arches"] if a!=t["native_arch"]), t["max_glibc"])' "$TARGET")
MAX_GLIBC=${ARCHES##* }; ARCHES=${ARCHES% *}
for arch in $ARCHES; do
  log "cross-arch wheels for $arch (binary only, hash-checked against uv.lock)"
  python3 "$WORK/scripts/cross_arch.py" "$OUT/wheelhouse" "$B/locked.txt" "$arch" "$MAX_GLIBC" > "$B/cross-$arch.txt"
  echo "compiled packages needing $arch wheels: $(grep -oE '^[A-Za-z0-9_.-]+==' "$B/cross-$arch.txt" | tr -d = | xargs)"
  # shellcheck disable=SC2046
  python3 -m pip download -q --require-hashes --no-deps --only-binary=:all: \
    --implementation cp --python-version "$(python3 -c 'import sys;print(f"{sys.version_info[0]}{sys.version_info[1]}")')" \
    $(python3 "$WORK/scripts/cross_arch.py" --platforms "$arch" "$MAX_GLIBC") \
    -r "$B/cross-$arch.txt" -d "$B/dl-$arch"
  cp "$B"/dl-"$arch"/*.whl "$OUT/wheelhouse/"
done

log "runtime requirements.txt (offline by construction, hashes = shipped wheel bytes)"
python3 "$WORK/scripts/make_runtime_reqs.py" "$OUT" "$RELEASE_ID" "$TARGET" > "$OUT/requirements.txt"
cat "$OUT/requirements.txt"

log "smoke test: clean venv, install exactly like a runtime would, from another cwd"
python3 -m venv "$B/smoke"
( cd / && env -u PIP_INDEX_URL "$B/smoke/bin/pip" install -q -r "$OUT/requirements.txt" )
if [[ -f $PROJ/import_smoke.py ]]; then "$B/smoke/bin/python" "$PROJ/import_smoke.py"
else echo "WARNING: no import_smoke.py in project; install verified, imports not exercised"; fi

log "manifest + signature"
GIT_SHA=${GIT_SHA:-unknown} IMAGE_REF=${IMAGE_REF:-unknown} \
  python3 "$WORK/scripts/write_manifest.py" "$OUT" "$RELEASE_ID" "$PROJ/targets.json" "$TARGET" "$B/pyproject.toml" "$B/uv.lock"
openssl pkeyutl -sign -rawin -inkey "$SIGNING_KEY_FILE" -in "$OUT/manifest.json" -out "$OUT/manifest.sig"
python3 "$WORK/src/wheelhouse_checks/verify_release.py" "$OUT" --pubkey "$WORK/src/wheelhouse_checks/release-signing.pub.pem" --openssl
rm -f ~/.netrc
echo "built $OUT"
