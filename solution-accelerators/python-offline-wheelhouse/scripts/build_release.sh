#!/usr/bin/env bash
# Build one offline release per target in the project's targets.json, straight
# from uv.lock. No Docker, no signing key.
#   scripts/build_release.sh [project_dir] [out_dir]      (defaults: example-project, out)
# Needs: uv (the version pinned in pyproject.toml), python3 >= 3.11 with pip >= 22.2,
#        and network access to the mirror. Credentials: UV_INDEX_NEXUS_USERNAME/PASSWORD.
#        TLS with an internal CA: SSL_CERT_FILE.
# Prints the release directory of each target on stdout.
set -euo pipefail
python3 -c "import sys; sys.exit(sys.version_info < (3, 11))" || { echo "needs python3 >= 3.11 on PATH (found $(python3 --version 2>&1))" >&2; exit 1; }
HERE=$(cd "$(dirname "$0")" && pwd)
PROJECT_DIR=$(realpath "${1:-${PROJECT_DIR:-example-project}}")
OUT_ROOT=$(realpath -m "${2:-${OUT_DIR:-out}}")
T=$(mktemp -d); trap 'rm -rf "$T"' EXIT

# --locked fails if uv.lock doesn't match pyproject.toml: CI never builds from a
# resolution nobody reviewed. --no-emit-project: dependencies only.
uv export --project "$PROJECT_DIR" --locked --no-dev --no-emit-project --no-header -q -o "$T/locked.txt"

python3 -c 'import json,sys
for t in json.load(open(sys.argv[1]))["targets"]:
    print(t["name"], t["python"], t["max_glibc"], " ".join(t["arches"]))' "$PROJECT_DIR/targets.json" |
while read -r name py glibc arches; do
  rid=$(python3 "$HERE/release_id.py" "$PROJECT_DIR" "$name")
  out=$OUT_ROOT/$rid/$name
  if [[ -f $out/requirements.txt ]]; then echo "$out"; continue; fi
  echo "== $name: release $rid (Python $py, linux/${arches// /+}, glibc <= ${glibc/_/.})" >&2
  rm -rf "$out"; mkdir -p "$out"
  # shellcheck disable=SC2046
  python3 "$HERE/fetch_wheels.py" --lock "$PROJECT_DIR/uv.lock" --export "$T/locked.txt" --out "$T/$rid/$name" \
    --python "$py" --max-glibc "$glibc" $(printf -- '--arch %s ' $arches)
  uv export --project "$PROJECT_DIR" --frozen --no-dev --no-emit-project --format cyclonedx1.5 -q -o "$T/$rid/$name/sbom.cdx.json"

  # Prove pip resolves the whole set offline on every arch, without that machine.
  for arch in $arches; do
    plats=$(for g in $(seq 17 "${glibc#2_}"); do printf -- '--platform manylinux_2_%s_%s ' "$g" "$arch"; done)
    # shellcheck disable=SC2086
    python3 -m pip install -q --disable-pip-version-check --dry-run --ignore-installed --target "$T/dry-$arch" \
      --only-binary=:all: --implementation cp --python-version "$py" $plats -r "$T/$rid/$name/requirements.txt" >&2
    echo "   resolves offline on linux/$arch" >&2
  done
  python3 "$HERE/../src/wheelhouse_checks/verify_release.py" "$T/$rid/$name" >&2
  mv "$T/$rid/$name/wheelhouse" "$T/$rid/$name/sbom.cdx.json" "$out/"
  mv "$T/$rid/$name/requirements.txt" "$out/"   # last: it only appears once everything passed
  echo "$out"
done
