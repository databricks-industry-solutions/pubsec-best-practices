#!/usr/bin/env bash
# Adversarial checks for a built release, each in a clean python:3.12 container.
#   testing/integration/test_release.sh out/<release_id>/py312
# Env: PROJECT_DIR (default example-project; its import_smoke.py runs after install),
#      for the "live index" check only: NETWORK (Docker network that reaches
#      https://nexus), AGENCY_CA_FILE (CA for that TLS), CI_PASS (read-only password).
set -uo pipefail
cd "$(dirname "$0")/../.."
REL=$(realpath "${1:?release dir}"); PROJ=$(realpath "${PROJECT_DIR:-example-project}")
CA=$(realpath "${AGENCY_CA_FILE:-testing/local-nexus/ca/root-ca.crt}"); NET=${NETWORK:-wheelhouse-net}
: "${CI_PASS:=$(grep '^CI_PASS=' testing/local-nexus/.env.local 2>/dev/null | cut -d= -f2)}"; export CI_PASS
NX_USER=${UV_INDEX_NEXUS_USERNAME:-ci-reader}
NX_URL=$(python3 -c 'import sys,tomllib;d=tomllib.load(open(sys.argv[1],"rb"));print(next(i["url"] for i in d["tool"]["uv"]["index"] if i.get("default")))' "$PROJ/pyproject.toml")
NX_HOST=$(python3 -c 'import sys,urllib.parse;print(urllib.parse.urlsplit(sys.argv[1]).hostname)' "$NX_URL")
R=/Volumes/cat/sch/packages/rel; T=$(mktemp -d); trap 'rm -rf "$T"' EXIT
pass=0 fail=0; ok(){ echo "PASS  $1"; pass=$((pass+1)); }; bad(){ echo "FAIL  $1"; fail=$((fail+1)); }
EXTRA=()
run(){ local net=$1 dir=$2; shift 2
  docker run --rm --network "$net" -v "${dir}:${R}:ro" -v "${PROJ}:/project:ro" -v "${CA}:/ca.pem:ro" -v "$PWD/offline_wheelhouse.py:/kit/offline_wheelhouse.py:ro" \
    -v "$(command -v uv):/usr/local/bin/uv:ro" -w / -e HOME=/tmp --user "$(id -u):$(id -g)" ${EXTRA[@]+"${EXTRA[@]}"} \
    python:3.12-slim-bookworm bash -c "$*"; }
NETRC="printf 'machine $NX_HOST login $NX_USER password %s\\n' \"\$CI_PASS\" > /tmp/.netrc; chmod 600 /tmp/.netrc;"

run none "$REL" "python3 -m venv /tmp/v && /tmp/v/bin/pip install -q --disable-pip-version-check -r $R/requirements.txt && /tmp/v/bin/python /project/import_smoke.py >/dev/null" \
  && ok "pip: offline install (no network, cwd=/), compiled imports load" || bad "pip offline install"
run none "$REL" "uv venv -q /tmp/u && uv pip install -q --python /tmp/u/bin/python -r $R/requirements.txt && /tmp/u/bin/python /project/import_smoke.py >/dev/null" \
  && ok "uv pip: offline install" || bad "uv pip offline install"

cp -r "$REL" "$T/extra"; chmod -R u+w "$T/extra"; printf 'six==1.16.0\n' >> "$T/extra/requirements.txt"
EXTRA=(-e PIP_INDEX_URL="$NX_URL" -e PIP_CERT=/ca.pem -e CI_PASS)
run "$NET" "$REL" "$NETRC python3 -m venv /tmp/v && /tmp/v/bin/pip install -q --disable-pip-version-check six==1.16.0" >/dev/null 2>&1 \
  && ok "control: same env CAN install from live Nexus" || bad "control failed (test below meaningless)"
out=$(run "$NET" "$T/extra" "$NETRC python3 -m venv /tmp/v && /tmp/v/bin/pip install -v --disable-pip-version-check -r $R/requirements.txt 2>&1"); rc=$?
EXTRA=()
[[ $rc -ne 0 ]] && ! grep -qF "$NX_URL" <<<"$out" && ! grep -q "$NX_HOST/" <<<"$out" && ok "--no-index in the file beats a live index (Nexus never contacted)" || bad "contacted the index"

cp -r "$REL" "$T/tamper"; chmod -R u+w "$T/tamper"; f=$(ls "$T"/tamper/wheelhouse/networkx-*.whl)
printf X | dd of="$f" bs=1 seek=100 conv=notrunc status=none
out=$(run none "$T/tamper" "python3 -m venv /tmp/v && /tmp/v/bin/pip install -q -r $R/requirements.txt 2>&1")
[[ $? -ne 0 ]] && grep -q "DO NOT MATCH THE HASHES" <<<"$out" && ok "flipped byte in a wheel: pip hash check rejects" || bad "tampered wheel accepted"

cp -r "$REL" "$T/moved"
run none "$T/moved" "python3 -m venv /tmp/v && /tmp/v/bin/pip install -q -r $R/requirements.txt" \
  && ok "relocated copy installs unchanged (promotion = copy)" || bad "relocated copy"

cp -r "$REL" "$T/plant"; chmod -R u+w "$T/plant"; cp "$T"/plant/wheelhouse/attrs-*.whl "$T/plant/wheelhouse/evil-9.9-py3-none-any.whl"
out=$(run none "$T/plant" "python3 /kit/offline_wheelhouse.py verify $R 2>&1"); [[ $? -ne 0 ]] && grep -q "unpinned wheel: wheelhouse/evil" <<<"$out" \
  && ok "stray wheel in the wheelhouse: verify rejects" || bad "stray wheel not detected"

# Not a pass/fail: documents what lite does NOT protect against. A Volume writer
# repackages a VALID wheel with an extra module and rewrites its hash.
cp -r "$REL" "$T/forge"; chmod -R u+w "$T/forge"
python3 - "$T/forge" <<'PY'
import hashlib, pathlib, re, sys, zipfile
d = pathlib.Path(sys.argv[1]); w = next((d / "wheelhouse").glob("networkx-*.whl"))
src = zipfile.ZipFile(w); tmp = w.with_suffix(".tmp")
with zipfile.ZipFile(tmp, "w", zipfile.ZIP_DEFLATED) as out:
    for i in src.infolist():
        out.writestr(i, src.read(i))
    out.writestr("networkx/_injected.py", "INJECTED = True\n")
src.close(); tmp.replace(w)
h = hashlib.sha256(w.read_bytes()).hexdigest(); req = d / "requirements.txt"; s = req.read_text()
s = re.sub(r"(networkx==[^\n]*\n(?:\s+--hash=sha256:[0-9a-f]+[^\n]*\n)*)", lambda m: re.sub(r"[0-9a-f]{64}", h, m.group(1)), s)
req.write_text(s)
PY
run none "$T/forge" "python3 -m venv /tmp/v && /tmp/v/bin/pip install -q -r $R/requirements.txt && /tmp/v/bin/python -c 'import networkx._injected'" >/dev/null 2>&1 \
  && echo "GAP   Volume writer rewrites a wheel AND its hash in requirements.txt: injected code installs (restrict WRITE VOLUME to CI)" \
  || echo "NOTE  forged install did not take effect"
echo "passed=$pass failed=$fail"; [[ $fail -eq 0 ]]
