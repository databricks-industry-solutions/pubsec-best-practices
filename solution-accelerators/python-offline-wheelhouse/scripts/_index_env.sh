# Sourced inside build containers. Configures pip AND uv to use ONLY the Nexus
# index declared in pyproject.toml, with credentials from env and an optional
# agency root CA. Nothing here can point at public PyPI.
NEXUS_URL=$(python3 -c 'import tomllib;d=tomllib.load(open("/project/pyproject.toml","rb"));print(next(i["url"] for i in d["tool"]["uv"]["index"] if i.get("default")))')
NEXUS_HOST=$(python3 -c 'import sys,urllib.parse;print(urllib.parse.urlsplit(sys.argv[1]).hostname)' "$NEXUS_URL")
# Credentials via netrc (pip) and UV_INDEX_NEXUS_* (uv): never in URLs or logs.
( umask 077; printf 'machine %s login %s password %s\n' "$NEXUS_HOST" "$UV_INDEX_NEXUS_USERNAME" "$UV_INDEX_NEXUS_PASSWORD" > "$HOME/.netrc" )
export PIP_INDEX_URL=$NEXUS_URL PIP_DISABLE_PIP_VERSION_CHECK=1 PIP_NO_INPUT=1
# Agency CA: pip uses certifi (not the OS store) and uv uses webpki roots, so
# both must be pointed at a bundle that includes the agency root explicitly.
if [[ -n ${AGENCY_CA_FILE:-} ]]; then
  cat /etc/ssl/certs/ca-certificates.crt "$AGENCY_CA_FILE" > "$HOME/ca-bundle.pem"
  export PIP_CERT=$HOME/ca-bundle.pem SSL_CERT_FILE=$HOME/ca-bundle.pem
fi
