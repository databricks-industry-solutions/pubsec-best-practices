#!/usr/bin/env bash
# LOCAL TESTING ONLY: run a command on a stand-in "build host" that can reach the
# local Nexus: a python:3.12 container on its Docker network, with the read-only
# CI credentials, the private CA, and uv installed from Nexus. In production your
# CI runner reaches the mirror directly and needs none of this.
#   testing/local-nexus/run.sh python3 offline_wheelhouse.py build --project example-project
#   testing/local-nexus/run.sh uv lock --project example-project
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd); ACC=$(cd "$HERE/../.." && pwd)
NETWORK=${NETWORK:-wheelhouse-net}
[[ -f $HERE/.env.local && -f $HERE/ca/root-ca.crt ]] || { echo "run testing/local-nexus/up.sh first" >&2; exit 1; }
CI_PASS=$(grep '^CI_PASS=' "$HERE/.env.local" | cut -d= -f2); export CI_PASS
UV_VERSION=$(python3 -c 'import re,sys;print(re.search(r"required-version\s*=\s*\"==([^\"]+)\"",open(sys.argv[1]).read()).group(1))' "$ACC/example-project/pyproject.toml")
docker run --rm --network "$NETWORK" -v "$ACC:/acc" -w /acc --user "$(id -u):$(id -g)" \
  -e HOME=/tmp -e UV_PYTHON_DOWNLOADS=never -e UV_INDEX_NEXUS_USERNAME=ci-reader -e UV_INDEX_NEXUS_PASSWORD="$CI_PASS" \
  -e CI_PASS -e UV_VERSION="$UV_VERSION" python:3.12-slim-bookworm bash -c '
    set -euo pipefail
    cat /etc/ssl/certs/ca-certificates.crt /acc/testing/local-nexus/ca/root-ca.crt > /tmp/ca.pem
    export SSL_CERT_FILE=/tmp/ca.pem PIP_CERT=/tmp/ca.pem PIP_DISABLE_PIP_VERSION_CHECK=1
    (umask 077; printf "machine nexus login ci-reader password %s\n" "$CI_PASS" > /tmp/.netrc)
    python3 -m pip install -q --index-url https://nexus/repository/pypi-proxy/simple/ --target /tmp/tools "uv==$UV_VERSION"
    export PATH=/tmp/tools/bin:$PATH
    "$@"' _ "$@"
