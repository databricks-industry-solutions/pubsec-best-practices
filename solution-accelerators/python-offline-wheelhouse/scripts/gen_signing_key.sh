#!/usr/bin/env bash
# Generate an ed25519 release-signing keypair for LOCAL TESTING.
#   private: keys/release-signing.key.pem               (gitignored; never commit)
#   public:  src/wheelhouse_checks/release-signing.pub.pem  (commit this: it ships
#            with the code and the bundle, NOT with the Volume, so write access to
#            the Volume alone can't forge a release)
# In production, keep the private key in a KMS/HSM and sign in CI (e.g. cosign + KMS).
set -euo pipefail
cd "$(dirname "$0")/.."
PRIV=keys/release-signing.key.pem
PUB=src/wheelhouse_checks/release-signing.pub.pem
if [[ -f $PRIV ]]; then echo "exists: $PRIV (delete it to rotate)"; else
  mkdir -p keys; (umask 077; openssl genpkey -algorithm ed25519 -out "$PRIV")
fi
openssl pkey -in "$PRIV" -pubout -out "$PUB"
echo "private key: $PRIV"; echo "public key:  $PUB"
