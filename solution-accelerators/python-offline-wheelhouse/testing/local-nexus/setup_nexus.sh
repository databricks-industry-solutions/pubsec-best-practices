#!/usr/bin/env bash
# LOCAL TESTING ONLY. Configures a real Sonatype Nexus 3 (started by up.sh) as a
# stand-in for your production Python mirror: a pypi-proxy repo, a read-only CI
# user, and anonymous access DISABLED, so the build must authenticate.
set -euo pipefail

NEXUS=${NEXUS:-http://localhost:8081}
CONTAINER=${CONTAINER:-wheelhouse-nexus}
CI_USER=${CI_USER:-ci-reader}
CI_PASS=${CI_PASS:?set CI_PASS}
ADMIN_PASS=${ADMIN_PASS:?set ADMIN_PASS}

echo "waiting for Nexus..."
until curl -fsS "$NEXUS/service/rest/v1/status/writable" >/dev/null 2>&1; do sleep 5; done

# First boot: rotate the generated admin password.
if docker exec "$CONTAINER" test -f /nexus-data/admin.password; then
  INIT=$(docker exec "$CONTAINER" cat /nexus-data/admin.password)
  curl -fsS -u "admin:$INIT" -X PUT -H 'Content-Type: text/plain' \
    "$NEXUS/service/rest/v1/security/users/admin/change-password" --data "$ADMIN_PASS"
fi
A=(-fsS -u "admin:$ADMIN_PASS" -H 'Content-Type: application/json')

# Nexus CE >= 3.77 returns 403 on every download until the EULA is accepted.
# Explicit opt-in only: ACCEPT_NEXUS_EULA=yes means a human agreed to
# https://links.sonatype.com/products/nxrm/ce-eula for this instance.
if [[ ${ACCEPT_NEXUS_EULA:-} == yes ]]; then
  curl "${A[@]}" "$NEXUS/service/rest/v1/system/eula" |
    python3 -c 'import sys,json;d=json.load(sys.stdin);d["accepted"]=True;print(json.dumps(d))' |
    curl "${A[@]}" -X POST "$NEXUS/service/rest/v1/system/eula" -d @-
else
  echo "NOTE: set ACCEPT_NEXUS_EULA=yes after reviewing the Sonatype CE EULA, or downloads will 403"
fi

# pypi proxy -> UPSTREAM (default pypi.org). In production this is whatever your
# mirror is allowed to reach; build clients never talk to it directly.
exists() { curl -s -o /dev/null -w '%{http_code}' -u "admin:$ADMIN_PASS" "$1" | grep -qx 200; }

# Create only what's missing; any other API error fails the script (set -e + curl -f).
if exists "$NEXUS/service/rest/v1/repositories/pypi-proxy"; then echo "repo pypi-proxy exists"; else
curl "${A[@]}" -X POST "$NEXUS/service/rest/v1/repositories/pypi/proxy" -d '{
  "name": "pypi-proxy", "online": true,
  "storage": {"blobStoreName": "default", "strictContentTypeValidation": true},
  "proxy": {"remoteUrl": "'"${UPSTREAM:-https://pypi.org/}"'", "contentMaxAge": 1440, "metadataMaxAge": 1440},
  "negativeCache": {"enabled": true, "timeToLive": 1440},
  "httpClient": {"blocked": false, "autoBlock": true}
}' || { echo "ERROR: creating pypi-proxy failed. Is UPSTREAM (${UPSTREAM:-https://pypi.org/}) resolvable from the Nexus container?" >&2; exit 1; }
fi

# Read-only role + CI user.
if exists "$NEXUS/service/rest/v1/security/roles/pypi-read"; then echo "role pypi-read exists"; else
curl "${A[@]}" -X POST "$NEXUS/service/rest/v1/security/roles" -d '{
  "id": "pypi-read", "name": "pypi-read", "description": "read pypi-proxy",
  "privileges": ["nx-repository-view-pypi-pypi-proxy-read", "nx-repository-view-pypi-pypi-proxy-browse"], "roles": []
}'
fi
if curl "${A[@]}" "$NEXUS/service/rest/v1/security/users?userId=$CI_USER" | grep -q "\"userId\" : \"$CI_USER\""; then echo "user $CI_USER exists"; else
curl "${A[@]}" -X POST "$NEXUS/service/rest/v1/security/users" -d "{
  \"userId\": \"$CI_USER\", \"firstName\": \"ci\", \"lastName\": \"reader\",
  \"emailAddress\": \"ci@example.invalid\", \"password\": \"$CI_PASS\",
  \"status\": \"active\", \"roles\": [\"pypi-read\"]
}"
fi

# No anonymous reads: unauthenticated clients get 401.
curl "${A[@]}" -X PUT "$NEXUS/service/rest/v1/security/anonymous" \
  -d '{"enabled": false, "userId": "anonymous", "realmName": "NexusAuthorizingRealm"}' >/dev/null

anon=$(curl -s -o /dev/null -w '%{http_code}' "$NEXUS/repository/pypi-proxy/simple/six/")
auth=$(curl -s -o /dev/null -w '%{http_code}' -u "$CI_USER:$CI_PASS" "$NEXUS/repository/pypi-proxy/simple/six/")
echo "anon probe: $anon (expect 401)   auth probe: $auth (expect 200)"
[[ $anon == 401 && $auth == 200 ]] || { echo "ERROR: Nexus is not configured correctly" >&2; exit 1; }
