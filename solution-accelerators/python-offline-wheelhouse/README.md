# Python Offline Wheelhouse: air-gapped Python dependencies in UC Volumes

Install Python dependencies on Databricks **without any job reaching a package index at
runtime**, and **without the build ever reaching public PyPI**. Packages are resolved only
through your private mirror (Sonatype Nexus here) and locked with
[`uv`](https://docs.astral.sh/uv/). A small build step turns `uv.lock` into a
**content-addressed, multi-arch release** on a Unity Catalog Volume, and every compute type
installs from that one release.

The Python counterpart to [`r-airgap-install`](../r-airgap-install/).

| Guarantee | How |
|---|---|
| No index access at runtime, on every compute type | `--no-index` and `--find-links wheelhouse` are written **inside** `requirements.txt`, so job libraries, serverless environments and `%pip` all inherit them. |
| Build never touches public PyPI | One `default = true` index in `pyproject.toml` (it replaces PyPI), authenticated. The build downloads only the wheel URLs recorded in `uv.lock`. |
| Exact bytes | Every wheel is checked against the sha256 in `uv.lock` when it's downloaded, and pip checks it again on every install. |
| Works on x86_64 and aarch64 | One wheelhouse with wheels for both arches; pip picks the matching one. Serverless *does* schedule onto Graviton. See [docs/results.md](docs/results.md). |
| No half-updated state, instant rollback | Releases are immutable at `releases/<release_id>/<target>/`. `requirements.txt`, the file jobs point at, is uploaded last. Rollback is changing one bundle variable. |
| What you tested is what runs in prod | Promotion copies bytes and re-checks them. It never rebuilds. |

**Scope:** every package must ship wheels for your targets (CPython 3.12, Linux x86_64 and
aarch64 by default). The build names any package that doesn't, before anything is
published. That covers most of the ecosystem; for the rest, build the wheel once and publish
it to your mirror.

**Trust model:** integrity rests on who can write the Volume. Someone with `WRITE VOLUME`
can replace a wheel *and* its hash in `requirements.txt`. Grant write to the CI service
principal only (see the production checklist).

[docs/developer-guide.md](docs/developer-guide.md) is the day-to-day workflow for pipeline
developers. [docs/results.md](docs/results.md) has what was tested, where, and what failed.
[docs/pitfalls.md](docs/pitfalls.md) lists failure modes this design avoids.

## How it works

```mermaid
flowchart LR
  pypi["Public PyPI"] -->|"proxied"| nexus["Nexus mirror"]

  subgraph build["Build side: inside your network"]
    dev["Developer edits<br/>pyproject.toml"] -->|"uv lock"| lock["uv.lock in Git<br/>exact versions, wheel URLs, sha256"]
    lock --> ci["CI runner<br/>uv export --locked<br/>fetch_wheels.py"]
  end

  nexus -->|"resolve"| lock
  nexus -->|"wheels for x86_64 + aarch64<br/>each hash-checked against uv.lock"| ci

  subgraph dbx["Databricks: installs never contact Nexus or PyPI"]
    vol[("UC Volume<br/>releases/release_id/py312/<br/>wheelhouse/ + requirements.txt")]
    vol --> sl["Serverless job<br/>environment: -r requirements.txt"]
    vol --> nb["Notebook<br/>%pip install -r requirements.txt"]
    vol --> cl["Classic job<br/>requirements library"]
  end

  ci -->|"publish once per lock change<br/>requirements.txt uploaded last"| vol
```

- **Nexus is only needed when the lock changes.** It's used to resolve dependencies into
  `uv.lock` and to download the wheels in CI. Jobs never touch it.
- **`uv.lock` already knows every file.** It records each wheel's URL on your mirror and its
  sha256 for every platform. The build reads it, keeps the wheels a CPython 3.12 Linux
  runtime can use on each target arch, downloads them and checks every byte. There's no
  `pip download`, no build container and no platform-tag flags, so the build host's own
  Python and architecture don't matter.
- **Release folders are named after the lock and never overwritten.** `release_id` is a hash
  of `uv.lock` and the target spec, so a changed lock gets a new folder.
- **The offline setting lives inside `requirements.txt`.** Its first two lines make all three
  install paths offline with no extra flags. pip installs whichever wheel matches the
  machine, and that wheel's hash must be in the file.
- **Not shown:** compute can still reach public PyPI unless egress is blocked (see the
  production checklist). On one GovCloud workspace, classic clusters couldn't read a
  catalog stored in the metastore's shared root bucket; a catalog with its own storage
  location worked (see [docs/results.md](docs/results.md)).

### The build, step by step

`scripts/build_release.sh <project_dir>` plus `scripts/fetch_wheels.py` (about 270 lines together):

1. `uv export --locked`: fails if `uv.lock` doesn't match `pyproject.toml`, so CI never
   builds from a resolution nobody reviewed.
2. `fetch_wheels.py`: for each exported package that a Linux target needs (environment
   markers are evaluated per arch, so macOS-only dependencies drop out), pick the compatible
   wheels from `uv.lock`, download them from Nexus and check each sha256. A package with no
   compatible wheel for an arch fails the build, with the package named.
3. Write `requirements.txt` = `--no-index`, `--find-links wheelhouse`, then the export's
   exact pins and hashes.
4. `uv export --format cyclonedx1.5`: an SBOM for your vulnerability scanner.
5. For each arch, `pip install --dry-run --platform … --no-index`: proves the whole set
   resolves offline on that arch, without needing that machine.
6. `verify_release.py`: the release is complete and consistent (every wheel pinned, every
   pin has a wheel, nothing extra).

A release directory:

```
releases/94c5f11684781b17/py312/
├── requirements.txt    # --no-index / --find-links wheelhouse / name==ver ; marker --hash=…
├── wheelhouse/*.whl    # x86_64 + aarch64 wheels for compiled packages, one wheel for pure ones
└── sbom.cdx.json       # CycloneDX, from uv.lock
```

## Using a release on each compute type

Point any consumer at the release's `requirements.txt`. Don't add `--index-url`,
`--extra-index-url` or per-wheel lists: the file carries everything.

| Compute | Configuration |
|---|---|
| Serverless job task | `environments[].spec.dependencies: ["-r /Volumes/…/requirements.txt"]` |
| Notebook | `%pip install -r /Volumes/…/requirements.txt`, then `dbutils.library.restartPython()` |
| Classic job / cluster | `libraries: [{requirements: /Volumes/…/requirements.txt}]` |

See [`resources/runtime_matrix.job.yml`](resources/runtime_matrix.job.yml) and
[docs/results.md](docs/results.md) for where each was tested. After installing, each task
runs `src/wheelhouse_checks/verify_env.py`, which:
- checks the release is complete and consistent,
- checks every pinned package that applies to that machine is installed at exactly the
  pinned version,
- runs the project's import smoke test,
- reports whether public PyPI is reachable from that compute (informational).

## Quickstart (local mirror + your workspace)

Prerequisites: Docker, Python ≥ 3.11 as `python3`, the Databricks CLI (tested with v1.28.0),
and a schema where you can create a Volume.

```bash
cd solution-accelerators/python-offline-wheelhouse

# 0. A local stand-in for your mirror: real Nexus 3 CE behind TLS from a private CA.
#    Nexus CE returns 403 on downloads until its EULA is accepted. Review
#    https://links.sonatype.com/products/nxrm/ce-eula, then opt in explicitly:
ACCEPT_NEXUS_EULA=yes bash local-nexus/up.sh       # UPSTREAM=<mirror> if pypi.org is blocked

# 1. Build and test a release. local-nexus/run.sh runs a command on a stand-in "build
#    host" that can reach the local Nexus; in CI, run the scripts directly.
bash local-nexus/run.sh scripts/build_release.sh example-project out
RID=$(python3 scripts/release_id.py example-project py312)
bash tests/integration/test_release.sh out/$RID/py312
bash tests/integration/test_stale_lock.sh

# 2. Publish and run the compute matrix
export DATABRICKS_CONFIG_PROFILE=<profile> BUNDLE_VAR_catalog=<catalog> BUNDLE_VAR_schema=<schema>
databricks volumes create $BUNDLE_VAR_catalog $BUNDLE_VAR_schema packages MANAGED
bash scripts/publish.sh out/$RID/py312 /Volumes/$BUNDLE_VAR_catalog/$BUNDLE_VAR_schema/packages
databricks bundle deploy --var release_id=$RID
databricks bundle run runtime_matrix --var release_id=$RID
python3 scripts/summarize_run.py dev $RID      # non-zero on any failed OR retried attempt

# Promotion (byte copy + check; never a rebuild)
databricks volumes create $BUNDLE_VAR_catalog $BUNDLE_VAR_schema packages_prod MANAGED
bash scripts/promote.sh $RID py312 /Volumes/$BUNDLE_VAR_catalog/$BUNDLE_VAR_schema/packages \
                                   /Volumes/$BUNDLE_VAR_catalog/$BUNDLE_VAR_schema/packages_prod
databricks bundle deploy -t prod --var release_id=$RID

bash local-nexus/down.sh                          # remove the local mirror
```

To pin your own dependencies, replace `example-project/` (or pass another project directory).
It needs `pyproject.toml` with a single `default = true` index, `targets.json`, and optionally
`import_smoke.py`. Run `uv lock` and commit `uv.lock`. See the
[developer guide](docs/developer-guide.md).

`summarize_run.py` treats a failed first attempt as a failure even when the retry passed.
That's deliberate: automatic retries hid an aarch64 problem in testing.

## Production checklist

- [ ] **Mirror:** set the index `url` in your project's `pyproject.toml` to your Nexus (for
      example `https://nexus.example.internal/repository/pypi-proxy/simple/`) and re-lock.
      A Nexus *proxy* fetches anything on PyPI on demand. For an allowlist, use Nexus
      Firewall/IQ policies or a curated hosted repo.
- [ ] **CI:** copy [`ci/github-actions/hydrate-wheelhouse.yml`](ci/github-actions/hydrate-wheelhouse.yml).
      It needs a self-hosted runner inside your network, runs on `main` only behind a GitHub
      Environment gate, authenticates to Databricks with OIDC (no PAT), and pins actions by
      commit SHA.
- [ ] **TLS:** give the runner a CA bundle with your internal root and set `SSL_CERT_FILE`.
      Both uv and the build read it.
- [ ] **Volume permissions:** this is the integrity control. `WRITE VOLUME` on the packages
      Volume for the CI service principal only; `READ VOLUME` for job identities.
- [ ] **Vulnerability gate:** point the SBOM step at your scanner.
- [ ] **Egress:** the packaging can't stop a user's own `%pip install foo`. Public PyPI was
      reachable from every compute type tested. Enforce it with serverless network policies
      and classic VPC egress rules, and set the workspace default Python package repository
      to your mirror.
- [ ] **Classic compute and Volumes:** put the packages Volume in a catalog with its own
      storage location, and run the `debug_classic_volume` task before relying on it. On one
      GovCloud workspace, classic compute got S3 AccessDenied on a catalog stored in the
      metastore's shared root bucket, while the workspace's own catalog worked. If neither
      works, the `classic_fallback` bundle target installs the same release from workspace
      files. See [docs/results.md](docs/results.md).
- [ ] **Preinstalled packages:** Databricks `%pip` applies immutable constraints for core
      packages. Keep the dependency set minimal or constrain it to the target runtime's
      published package versions.

## Layout

```
python-offline-wheelhouse/
├── example-project/        # the dependency set being pinned (pyproject, uv.lock, targets, smoke test)
├── scripts/                # build_release + fetch_wheels, publish, promote, release_id, summarize_run
├── src/wheelhouse_checks/  # runtime checks shipped with the bundle
├── resources/              # bundle job: the compute matrix
├── notebooks/              # %pip path
├── local-nexus/            # local mirror stand-in + run.sh build host (testing only)
├── ci/github-actions/      # adopter CI template (inactive here)
├── tests/                  # pytest unit tests (no Docker) + integration/ (Docker + Nexus)
├── docs/                   # developer-guide.md, results.md, pitfalls.md
├── databricks.yml
└── pyproject.toml          # test tooling only
```

## Tests

- `uv run pytest`: unit tests, run by this repo's CI. They run the real build code against a
  fake `uv.lock` whose wheels are local files: wheel-tag selection (Python version, ABI,
  glibc, musl, arch), platform-only dependencies, missing wheels, a mirror serving different
  bytes, a stale export. They also check releases for flipped bytes, stray or missing
  wheels, unexpected files, partial uploads and relocation, and that the committed lock is
  Nexus-only and has wheels for every target. One test documents the trust boundary above.
- `tests/integration/test_release.sh`: in clean containers, offline install with pip and uv,
  `--no-index` in the file beating a live authenticated index (with a positive control),
  pip's hash check, and stray-wheel detection.
- `tests/integration/test_stale_lock.sh`: editing `pyproject.toml` without re-locking fails
  the build before anything is downloaded.

## Not covered

Packages that ship only source distributions (see Scope), standard (shared) access mode
clusters (Volume library paths must be on the metastore artifact allowlist), Lakeflow
pipeline environments, Model Serving, aarch64 *classic* clusters (expected to work with the
same wheelhouse, but untested), signed provenance beyond Volume permissions, and egress
enforcement itself.
