# Python Offline Wheelhouse: signed, air-gapped Python dependencies in UC Volumes

Install Python dependencies on Databricks **without any job reaching a package
index at runtime**, and **without the build ever reaching public PyPI**.
Packages are resolved only through your private mirror (Sonatype Nexus here), locked with
[`uv`](https://docs.astral.sh/uv/), and built into a **signed, content-addressed,
multi-arch release** on a Unity Catalog Volume. Every compute type installs from
that one release.

The Python counterpart to [`r-airgap-install`](../r-airgap-install/).

| Guarantee | How |
|---|---|
| No index access at runtime, on every compute type | `--no-index` and `--find-links wheelhouse` are written **inside** `requirements.txt`, so job libraries, serverless environments and `%pip` all inherit them. |
| Build never touches public PyPI | One `default = true` index in `pyproject.toml` (it replaces PyPI) and authenticated Nexus. uv itself is bootstrapped from Nexus, hash-checked. |
| Exact bytes, tamper-evident | Every wheel is hash-pinned in `requirements.txt`. `manifest.json` (every file's sha256) is signed with ed25519. The **public key ships with your code, not the Volume**, so write access to the Volume alone can't forge a release. |
| Works on x86_64 and aarch64 | One wheelhouse with wheels for both arches; pip picks the matching one. Serverless *does* schedule onto Graviton. See [docs/results.md](docs/results.md). |
| No half-updated state, instant rollback | Releases are immutable at `releases/<release_id>/<target>/`, `manifest.json` is uploaded last, and rollback is changing one bundle variable. |
| What you tested is what runs in prod | Promotion copies bytes and re-verifies. It never rebuilds (wheels built from sdists aren't byte-reproducible). |

Tested end to end on a commercial AWS workspace and an AWS GovCloud workspace:
serverless environment versions 4 and 5, serverless notebooks, and classic DBR 16.4 LTS.
See [docs/results.md](docs/results.md) for what passed, what didn't, and why.
[docs/pitfalls.md](docs/pitfalls.md) lists the failure modes this design avoids.

## How it works

```
example-project/pyproject.toml ──scripts/dev_lock.sh──► example-project/uv.lock  (commit it)
                                      │
   scripts/build_release.sh  (one container per target, matching the runtime's Python)
     hydrate.sh: uv lock --check            ← CI never re-resolves; a stale lock fails here
               → uv export (hashes, no project line)
               → pip download --require-hashes          (native arch, from Nexus only)
               → pip wheel for sdist-only packages     (runtime has no index for build backends)
               → aarch64 binary wheels, hash-checked against uv.lock
               → requirements.txt  [--no-index, --find-links wheelhouse, every allowed hash]
               → offline smoke install → SBOM (CycloneDX) → manifest.json → ed25519 signature
                                      │
   tests/integration/*.sh   (offline install, --no-index vs a live index, tamper, forge, relocate)
                                      │
   scripts/publish.sh → /Volumes/<catalog>/<schema>/packages/releases/<release_id>/<target>/
   scripts/promote.sh → same bytes to the next environment (verified before and after)
                                      │
   databricks bundle deploy --var release_id=<id>   (every compute type reads the same file)
```

`release_id` = sha256(uv.lock + target spec + builder version), first 16 hex characters.

A release directory:

```
releases/2c61c37081ffb8a6/py312/
├── requirements.txt    # --no-index / --find-links wheelhouse / name==ver --hash=… (all arches)
├── wheelhouse/*.whl    # x86_64 + aarch64 for compiled packages, one wheel for pure ones
├── sbom.cdx.json       # CycloneDX from uv.lock
├── manifest.json       # provenance + sha256 of every file
└── manifest.sig        # ed25519 over manifest.json
```

## Using a release on each compute type

Point any consumer at the release's `requirements.txt`. Don't add `--index-url`,
`--extra-index-url` or per-wheel lists: the file carries everything.

| Compute | Configuration | Tested |
|---|---|---|
| Serverless job task | `environments[].spec.dependencies: ["-r /Volumes/…/requirements.txt"]` | env 4 and 5, x86_64 and aarch64 |
| Serverless notebook | `%pip install -r /Volumes/…/requirements.txt`, then `dbutils.library.restartPython()` | x86_64 and aarch64 |
| Classic job / cluster | `libraries: [{requirements: /Volumes/…/requirements.txt}]` | DBR 16.4 LTS |

See [`resources/runtime_matrix.job.yml`](resources/runtime_matrix.job.yml). After
installing, each task runs `src/wheelhouse_checks/verify_env.py`, which:
- checks the signature and file set,
- checks every locked package is installed at exactly the locked version,
- runs the project's import smoke test,
- reports whether public PyPI is reachable from that compute (informational).

## Quickstart (local mirror + your workspace)

Prerequisites: Docker, Python 3.12, `uv`, OpenSSL, the Databricks CLI (tested with v1.28.0), and a
schema where you can create a Volume.

```bash
cd solution-accelerators/python-offline-wheelhouse

# 0. A local stand-in for your mirror: real Nexus 3 CE behind TLS from a private CA.
#    Nexus CE returns 403 on downloads until its EULA is accepted. Review
#    https://links.sonatype.com/products/nxrm/ce-eula, then opt in explicitly:
ACCEPT_NEXUS_EULA=yes bash local-nexus/up.sh       # UPSTREAM=<mirror> if pypi.org is blocked

# 1. Signing key (local testing; use KMS/HSM in production)
bash scripts/gen_signing_key.sh

# 2. Build and test a release
set -a; . local-nexus/.env.local; set +a
export NETWORK=wheelhouse-net UV_INDEX_NEXUS_USERNAME=ci-reader UV_INDEX_NEXUS_PASSWORD=$CI_PASS \
       AGENCY_CA_FILE=$PWD/local-nexus/ca/root-ca.crt SIGNING_KEY_FILE=$PWD/keys/release-signing.key.pem
bash scripts/build_release.sh
RID=$(python3.12 scripts/release_id.py example-project py312)
bash tests/integration/test_release.sh out/$RID/py312
bash tests/integration/test_stale_lock.sh

# 3. Publish and run the compute matrix
export DATABRICKS_CONFIG_PROFILE=<profile> BUNDLE_VAR_catalog=<catalog> BUNDLE_VAR_schema=<schema>
databricks volumes create $BUNDLE_VAR_catalog $BUNDLE_VAR_schema packages MANAGED
bash scripts/publish.sh out/$RID/py312 /Volumes/$BUNDLE_VAR_catalog/$BUNDLE_VAR_schema/packages
databricks bundle deploy --var release_id=$RID
databricks bundle run runtime_matrix --var release_id=$RID
python3.12 scripts/summarize_run.py dev $RID     # non-zero on any failed OR retried attempt

# Promotion (byte copy + verify; never a rebuild)
databricks volumes create $BUNDLE_VAR_catalog $BUNDLE_VAR_schema packages_prod MANAGED
bash scripts/promote.sh $RID py312 /Volumes/$BUNDLE_VAR_catalog/$BUNDLE_VAR_schema/packages \
                                   /Volumes/$BUNDLE_VAR_catalog/$BUNDLE_VAR_schema/packages_prod
databricks bundle deploy -t prod --var release_id=$RID

bash local-nexus/down.sh                          # remove the local mirror
```

To pin your own dependencies, replace `example-project/` (or set `PROJECT_DIR`).
It needs `pyproject.toml` with a single `default = true` index, `targets.json`,
and optionally `import_smoke.py`. Run `scripts/dev_lock.sh` and commit `uv.lock`.

`summarize_run.py` treats a failed first attempt as a failure even when the retry
passed. That's deliberate: retries hid the aarch64 problem in testing.

## Production checklist

- [ ] **Mirror:** set the index `url` in your project's `pyproject.toml` to your Nexus
      (for example `https://nexus.example.internal/repository/pypi-proxy/simple/`) and re-lock.
      A Nexus *proxy* fetches anything on PyPI on demand. For an allowlist, use Nexus
      Firewall/IQ policies or a curated hosted repo.
- [ ] **CI:** copy [`ci/github-actions/hydrate-wheelhouse.yml`](ci/github-actions/hydrate-wheelhouse.yml).
      It needs a self-hosted runner inside your network, runs on `main` only behind a
      GitHub Environment gate, authenticates to Databricks with OIDC (no PAT), and pins
      actions by commit SHA.
- [ ] **TLS:** bake your root CA into the runner and set `AGENCY_CA_FILE`. pip uses certifi
      and uv uses its own roots, so both need the bundle explicitly.
- [ ] **Signing:** keep the private key in KMS/HSM (for example cosign + KMS). Commit only
      `src/wheelhouse_checks/release-signing.pub.pem`.
- [ ] **Volume permissions:** `WRITE VOLUME` on the packages Volume for the CI service
      principal only; `READ VOLUME` for job identities.
- [ ] **Vulnerability gate:** point the SBOM step at your scanner.
- [ ] **Egress:** the packaging can't stop a user's own `%pip install foo`. Public PyPI was
      reachable from every compute type tested. Enforce it with serverless network policies
      and classic VPC egress rules, and set the workspace default Python package repository
      to your mirror.
- [ ] **Classic compute and Volumes:** run the `debug_classic_volume` task first. On one
      GovCloud workspace, classic compute couldn't read UC managed storage at all (S3
      AccessDenied). The `classic_fallback` bundle target serves the same signed release
      from workspace files instead. See [docs/results.md](docs/results.md).
- [ ] **Preinstalled packages:** Databricks `%pip` applies immutable constraints for core
      packages. Keep the dependency set minimal or constrain it to the target runtime's
      published package versions.

## Layout

```
python-offline-wheelhouse/
├── example-project/        # the dependency set being pinned (pyproject, uv.lock, targets, smoke test)
├── scripts/                # dev_lock, build_release/hydrate, publish, promote, release_id, summarize_run
├── src/wheelhouse_checks/  # runtime verification shipped with the bundle (+ your public key)
├── resources/              # bundle job: the compute matrix
├── notebooks/              # %pip path
├── local-nexus/            # local mirror stand-in (testing only)
├── ci/github-actions/      # adopter CI template (inactive here)
├── tests/                  # pytest unit tests (no Docker) + integration/ (Docker + Nexus)
├── docs/                   # results.md, pitfalls.md
├── databricks.yml
└── pyproject.toml          # test tooling only
```

## Tests

- `uv run pytest`: 21 unit tests, run by this repo's CI. They build real signed releases
  in a temp directory and attack them: flipped bytes, planted wheel, missing file, forged
  manifest, wrong key, requirements/wheelhouse mismatch, relocation. They also check that
  the committed lock never references public PyPI.
- `tests/integration/test_release.sh`: in clean containers, offline install with pip and
  uv, `--no-index` in the file beating a live authenticated index (with a positive control),
  and pip's own hash checking.
- `tests/integration/test_stale_lock.sh`: editing `pyproject.toml` without re-locking fails
  the build before anything is downloaded.

## Not covered

Standard (shared) access mode clusters (Volume library paths must be on the metastore
artifact allowlist), Lakeflow pipeline environments, Model Serving, aarch64 *classic*
clusters (expected to work with the same wheelhouse, but untested), a KMS-backed signer,
and egress enforcement itself.
