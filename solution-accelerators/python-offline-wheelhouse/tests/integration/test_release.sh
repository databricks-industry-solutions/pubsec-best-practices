#!/usr/bin/env bash
# Adversarial tests for a built release. Each case runs in a fresh container.
#   tests/integration/test_release.sh out/<release_id>/<target>
# Env: UV_INDEX_NEXUS_USERNAME/PASSWORD, AGENCY_CA_FILE, NETWORK (for test 3 only).
set -uo pipefail
cd "$(dirname "$0")/../.."
PROJECT_DIR=$(realpath "${PROJECT_DIR:-example-project}")
REL=$(realpath "${1:?release dir}")
IMAGE=$(python3.12 -c 'import json,sys;print(json.load(open(sys.argv[1]))["targets"][0]["image"])' "$PROJECT_DIR/targets.json")
PUB=$PWD/src/wheelhouse_checks/release-signing.pub.pem
UV_BIN=${UV_BIN:-$(command -v uv)}
T=$(mktemp -d); trap 'rm -rf "$T"' EXIT
pass=0 fail=0
ok()  { echo "PASS  $1"; pass=$((pass+1)); }
bad() { echo "FAIL  $1"; fail=$((fail+1)); }
# run a command in a clean target container; release mounted read-only at a
# Volume-like path; cwd is / (NOT the release dir).
run() { local net=$1 dir=$2; shift 2
  docker run --rm --network "$net" -v "$dir:/Volumes/cat/sch/packages/rel:ro" -v "$PWD/src/wheelhouse_checks:/checks:ro" -v "$PROJECT_DIR:/project:ro" \
    -v "$UV_BIN:/usr/local/bin/uv:ro" -w / -e HOME=/tmp --user "$(id -u):$(id -g)" "${RUN_ENV[@]}" "$IMAGE" bash -c "$*"; }
NET=${NETWORK:-bridge}   # network that can reach Nexus (POC: poc-net)
RUN_ENV=()
R=/Volumes/cat/sch/packages/rel
VERIFY="python3 /checks/verify_release.py $R --pubkey /checks/release-signing.pub.pem --openssl"
# expect_fail <label> <regex the failure output must match> <net> <dir> <cmd>
# A negative test only passes if the command fails FOR THE EXPECTED REASON.
expect_fail() { local label=$1 why=$2 out rc; shift 2
  out=$(run "$@" 2>&1); rc=$?
  if [[ $rc -ne 0 ]] && grep -qE "$why" <<<"$out"; then ok "$label"
  else bad "$label (rc=$rc)"; echo "$out" | tail -3; fi; }

echo "### 1. offline install (no network at all) with pip, from another cwd"
run none "$REL" "python3 -m venv /tmp/v && /tmp/v/bin/pip install -q --disable-pip-version-check -r $R/requirements.txt && /tmp/v/bin/python /project/import_smoke.py" \
  && ok "pip offline install + compiled imports" || bad "pip offline install"

echo "### 2. offline install with uv pip (relative --find-links resolved by uv too)"
run none "$REL" "uv venv -q /tmp/u && uv pip install -q --python /tmp/u/bin/python -r $R/requirements.txt && /tmp/u/bin/python /project/import_smoke.py" \
  && ok "uv pip offline install" || bad "uv pip offline install"

echo "### 3. --no-index in the FILE beats a fully working index in the environment"
# Live, authenticated, TLS-trusted Nexus is configured via env for BOTH pip and
# uv. Control: without the header lines, six installs from Nexus (env is live).
# Test: with the header, it must fail without contacting Nexus.
NX=$(python3.12 -c 'import sys,tomllib;d=tomllib.load(open(sys.argv[1],"rb"));print(next(i["url"] for i in d["tool"]["uv"]["index"] if i.get("default")))' "$PROJECT_DIR/pyproject.toml")
NXHOST=$(python3.12 -c 'import sys,urllib.parse;print(urllib.parse.urlsplit(sys.argv[1]).hostname)' "$NX")
mkdir -p "$T/idx"; cp "${AGENCY_CA_FILE:?}" "$T/idx/ca.pem"
printf 'machine %s login %s password %s\n' "$NXHOST" "${UV_INDEX_NEXUS_USERNAME:?}" "${UV_INDEX_NEXUS_PASSWORD:?}" > "$T/idx/netrc"; chmod 644 "$T/idx/netrc" "$T/idx/ca.pem"
printf 'six==1.16.0\n' > "$T/idx/control.txt"
printf -- '--no-index\n--find-links wheelhouse\nsix==1.16.0\n' > "$T/idx/test.txt"
RUN_ENV=(-v "$T/idx:/idx:ro" -e PIP_INDEX_URL=$NX -e PIP_CERT=/idx/ca.pem
         -e UV_INDEX_URL=$NX -e SSL_CERT_FILE=/idx/ca.pem -e UV_INDEX_NEXUS_USERNAME -e UV_INDEX_NEXUS_PASSWORD)
run "$NET" "$REL" "cp /idx/netrc /tmp/.netrc && python3 -m venv /tmp/v && /tmp/v/bin/pip install -q --disable-pip-version-check -r /idx/control.txt" >/dev/null 2>&1 \
  && ok "control: same env DOES install six from Nexus" || bad "control failed (env not live; test 3 meaningless)"
out=$(run "$NET" "$REL" "cp /idx/netrc /tmp/.netrc && cd /tmp && python3 -m venv /tmp/v && /tmp/v/bin/pip install -v --disable-pip-version-check -r /idx/test.txt 2>&1"); rc=$?
if [[ $rc -ne 0 ]] && ! grep -q "nexus/repository" <<<"$out"; then ok "pip: --no-index in file wins (rc=$rc, Nexus never contacted)"
else bad "pip went to the index"; echo "$out" | tail -5; fi
out=$(run "$NET" "$REL" "cp /idx/netrc /tmp/.netrc; uv venv -q /tmp/u && uv pip install -v --python /tmp/u/bin/python -r /idx/test.txt 2>&1"); rc=$?
if [[ $rc -ne 0 ]] && ! grep -qE "GET https://nexus|nexus/repository/pypi-proxy/simple/six" <<<"$out"; then ok "uv pip: --no-index in file wins (rc=$rc, Nexus never contacted)"
else bad "uv pip went to the index"; echo "$out" | grep -iE "nexus|six" | tail -5; fi
RUN_ENV=()

echo "### 4. tampered wheel bytes -> verify_release AND pip hash-check both reject"
cp -r "$REL" "$T/tamper"; chmod -R u+w "$T/tamper"
whl=$(ls "$T"/tamper/wheelhouse/networkx-*.whl); printf 'X' | dd of="$whl" bs=1 seek=100 conv=notrunc status=none
expect_fail "verify_release rejects tampered wheel" "FAIL hash: wheelhouse/networkx" none "$T/tamper" "$VERIFY"
expect_fail "pip hash-check rejects tampered wheel" "DO NOT MATCH THE HASHES" none "$T/tamper" \
  "python3 -m venv /tmp/v && /tmp/v/bin/pip install -q -r $R/requirements.txt"

echo "### 5. extra (substituted) wheel dropped into the wheelhouse -> rejected"
cp -r "$REL" "$T/plant"; chmod -R u+w "$T/plant"
cp "$T/plant/wheelhouse/$(ls "$T/plant/wheelhouse" | head -1)" "$T/plant/wheelhouse/evil-9.9-py3-none-any.whl"
expect_fail "verify_release rejects planted wheel" "extra=\\['wheelhouse/evil" none "$T/plant" "$VERIFY"

echo "### 6. attacker with Volume write access rewrites manifest to match -> signature fails"
cp -r "$REL" "$T/forge"; chmod -R u+w "$T/forge"
python3.12 - "$T/forge" <<'EOF'
import sys, json, hashlib, pathlib
d = pathlib.Path(sys.argv[1]); w = next((d/"wheelhouse").glob("networkx-*.whl"))
w.write_bytes(w.read_bytes() + b"x")
m = json.loads((d/"manifest.json").read_text())
m["files"][f"wheelhouse/{w.name}"]["sha256"] = hashlib.sha256(w.read_bytes()).hexdigest()
(d/"manifest.json").write_text(json.dumps(m, indent=2, sort_keys=True) + "\n")
EOF
expect_fail "forged manifest rejected by signature" "FAIL signature" none "$T/forge" "$VERIFY"

echo "### 7. promotion = byte-identical copy to another path; still verifies + installs"
cp -r "$REL" "$T/prod"
if diff -r "$REL" "$T/prod" >/dev/null && run none "$T/prod" "$VERIFY >/dev/null && python3 -m venv /tmp/v && /tmp/v/bin/pip install -q -r $R/requirements.txt"; then
  ok "relocated release verifies + installs (no path rewriting)"; else bad "relocated release"; fi

echo; echo "passed=$pass failed=$fail"; [[ $fail -eq 0 ]]
