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
principal only (setup step 2).

Start with [Getting started](#getting-started).
[docs/developer-guide.md](docs/developer-guide.md) goes deeper on the developer workflow. [docs/results.md](docs/results.md) has what was tested, where, and what failed.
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
- **Not shown:** compute can still reach public PyPI unless egress is blocked (setup
  step 4). On one GovCloud workspace, classic clusters couldn't read a
  catalog stored in the metastore's shared root bucket; a catalog with its own storage
  location worked (see [docs/results.md](docs/results.md)).

## Getting started

Three parts. A platform team does **Part 1** once per workspace. Each pipeline repo does
**Part 2** once. **Part 3** is everyday use. Every command below was run as written while
building this accelerator, except the GitHub workflow itself (its steps were run by hand) and
the OIDC setup.

### Part 1: One-time setup (platform team)

**1. A Python mirror.** A Nexus (or similar) PyPI proxy reachable from your build runner, and
a read-only user for CI. A *proxy* fetches anything on PyPI on demand; for an allowlist, use
Nexus Firewall/IQ policies or a curated hosted repository.

**2. A Volume for releases, in a catalog with its own storage location.** On one GovCloud
workspace, classic clusters couldn't read a catalog that stored its data in the metastore's
shared root bucket (see [docs/results.md](docs/results.md)). Check that the catalog has a
`storage_root`, then create the schema and Volume:

```bash
databricks catalogs get <catalog> -o json | grep storage_root    # must not be empty
databricks schemas create <schema> <catalog>
databricks volumes create <catalog> <schema> packages MANAGED
```

Then grant access. Only CI may write; jobs only read. This is the integrity control: anyone
who can write the Volume can change what jobs install.

```sql
-- The CI service principal: publishes releases and reads them back to check them.
GRANT USE CATALOG  ON CATALOG <catalog>                  TO `<ci-service-principal>`;
GRANT USE SCHEMA   ON SCHEMA  <catalog>.<schema>          TO `<ci-service-principal>`;
GRANT READ VOLUME  ON VOLUME  <catalog>.<schema>.packages TO `<ci-service-principal>`;
GRANT WRITE VOLUME ON VOLUME  <catalog>.<schema>.packages TO `<ci-service-principal>`;

-- Each user, group or service principal your jobs run as: read only.
GRANT USE CATALOG  ON CATALOG <catalog>                  TO `<job-identity>`;
GRANT USE SCHEMA   ON SCHEMA  <catalog>.<schema>          TO `<job-identity>`;
GRANT READ VOLUME  ON VOLUME  <catalog>.<schema>.packages TO `<job-identity>`;
```

**3. A build runner and a CI identity.**
- A self-hosted CI runner inside your network that can reach Nexus and the workspace, with
  `python3` ≥ 3.11 (with pip) and a CA bundle that includes your internal root
  (`SSL_CERT_FILE`). The workflow installs the pinned `uv` from Nexus.
- A Databricks service principal for CI, with the Volume grants above and permission to
  deploy bundles. Authenticate it from GitHub with OIDC workload identity federation rather
  than a stored token.

**4. Egress controls (recommended).** The release never uses public PyPI, but a user's own
`%pip install foo` would. Public PyPI was reachable from every compute type tested. Block it
with serverless network policies and classic VPC egress rules, and set the workspace's default
Python package repository to your mirror.

### Part 2: Add it to a pipeline repo (once per repo)

The end state:

```
my-pipeline/
├── pyproject.toml              # your dependencies + the Nexus index (you edit this)
├── uv.lock                     # generated by uv (commit it)
├── targets.json                # Python version and architectures to build
├── databricks.yml              # your jobs, pointed at the release
├── src/                        # your pipeline code (unchanged)
├── tools/offline-wheelhouse/   # copied from this accelerator
└── .github/workflows/offline-wheelhouse.yml
```

**1. Copy the tools** from this accelerator into your repo:

```bash
ACC=<path to>/solution-accelerators/python-offline-wheelhouse
mkdir -p tools/offline-wheelhouse/src
cp -r "$ACC/scripts" tools/offline-wheelhouse/
cp -r "$ACC/src/wheelhouse_checks" tools/offline-wheelhouse/src/
cp "$ACC/example-project/targets.json" .
find tools -name __pycache__ -prune -exec rm -rf {} +
echo "out/" >> .gitignore        # build output: never commit it or sync it to the workspace
```

**2. Declare your dependencies** in `pyproject.toml` at the repo root:

```toml
[project]
name = "my-pipeline"
version = "0.1.0"
requires-python = ">=3.12,<3.13"
dependencies = [
    "requests==2.32.3",
]

[tool.uv]
package = false                              # a dependency set; your code ships with the bundle
required-version = "==0.13.5"                # lock output depends on the uv version
environments = ["sys_platform == 'linux'"]   # add "sys_platform == 'darwin'" if developers use Macs

[[tool.uv.index]]
name = "nexus"                               # credentials: UV_INDEX_NEXUS_USERNAME / _PASSWORD
url = "https://nexus.example.internal/repository/pypi-proxy/simple/"
default = true                               # replaces PyPI; don't add other indexes
```

Then run `uv lock` and commit `pyproject.toml`, `uv.lock` and `targets.json`.

**3. Point your jobs at the release.** Add these variables to your `databricks.yml` and
reference `requirements.txt` from every task that needs the packages:

```yaml
variables:
  catalog: {description: Catalog holding the packages Volume}
  schema: {description: Schema holding the packages Volume}
  release_id: {description: Set by CI on deploy}
  release_dir:
    default: /Volumes/${var.catalog}/${var.schema}/packages/releases/${var.release_id}/py312

resources:
  jobs:
    my_pipeline:
      name: my-pipeline
      environments:                       # serverless tasks
        - environment_key: default
          spec:
            environment_version: "4"
            dependencies: ["-r ${var.release_dir}/requirements.txt"]
      tasks:
        - task_key: transform_serverless
          environment_key: default
          spark_python_task: {python_file: ./src/transform.py}
        - task_key: transform_classic       # classic job cluster (definition not shown)
          job_cluster_key: classic
          libraries:
            - requirements: ${var.release_dir}/requirements.txt
          spark_python_task: {python_file: ./src/transform.py}
```

In a notebook, use `%pip install -r <release_dir>/requirements.txt` in the first cell and
`dbutils.library.restartPython()` in the next. Don't add `--index-url`, `--extra-index-url`
or per-wheel lists anywhere: `requirements.txt` carries `--no-index` and the wheel location
itself. Your code just imports the packages; it never calls `pip` or `uv`.

**4. Add the CI workflow.** Copy
[`ci/github-actions/hydrate-wheelhouse.yml`](ci/github-actions/hydrate-wheelhouse.yml) to
`.github/workflows/offline-wheelhouse.yml`. On each pull request it builds the release from
`uv.lock`. On merge to `main` it publishes the release to the Volume (a no-op if that lock is
already published) and deploys your bundle with `--var release_id=<id>`. Configure:

| Kind | Name | Value |
|---|---|---|
| Secret | `NEXUS_USER`, `NEXUS_PASSWORD` | the read-only Nexus user |
| Variable | `NEXUS_SIMPLE_URL` | e.g. `https://nexus.example.internal/repository/pypi-proxy/simple/` |
| Variable | `DATABRICKS_HOST`, `DATABRICKS_SP_CLIENT_ID` | workspace URL and the CI service principal |
| Variable | `CATALOG`, `SCHEMA` | where the `packages` Volume lives |
| Environment | `dev` | add required reviewers so publishing needs approval |
| Runner label | `mirror-net` | on your self-hosted runner |

Replace the SBOM step's placeholder with your vulnerability scanner (Nexus IQ, an internal
OSV mirror, ...).

**5. Ship the first release.** Open a pull request with steps 1 to 4 and merge it. To do the
same by hand, from a machine that can reach Nexus and the workspace:

```bash
export UV_INDEX_NEXUS_USERNAME=<user> UV_INDEX_NEXUS_PASSWORD=<password>
export SSL_CERT_FILE=<ca-bundle.pem>                 # if Nexus uses an internal CA
bash tools/offline-wheelhouse/scripts/build_release.sh . out
RID=$(python3 tools/offline-wheelhouse/scripts/release_id.py . py312)
bash tools/offline-wheelhouse/scripts/publish.sh out/$RID/py312 /Volumes/<catalog>/<schema>/packages
databricks bundle deploy --var catalog=<catalog> --var schema=<schema> --var release_id=$RID
databricks bundle run my_pipeline --var catalog=<catalog> --var schema=<schema> --var release_id=$RID
```

If a classic task fails with "The library file does not exist" even though the release is
on the Volume, classic compute can't read the Volume's storage. Confirm it from this
accelerator's folder with
`databricks bundle deploy --var catalog=<catalog> --var schema=<schema> --var release_id=$RID`
and then `databricks bundle run runtime_matrix --only debug_classic_volume` with the same
`--var` flags. If it shows `AccessDeniedException`, move the Volume to a catalog with its own
storage location, or use the `classic_fallback` bundle target as a last resort.

### Part 3: Day to day

**Add, upgrade or remove a dependency**

```bash
uv add 'pyyaml==6.0.2'                   # add (updates pyproject.toml and uv.lock)
uv lock --upgrade-package requests       # upgrade one package within its constraint
uv add 'requests==2.32.4'                # or move a pin
uv remove pyyaml                         # remove
uv add --group dev pytest                # test-only tools: never shipped in the release
uv sync && uv run pytest                 # run your tests against the locked versions
```

Commit `pyproject.toml` and `uv.lock` together and open a pull request. CI builds the new
release; merging publishes it to a new folder and deploys your jobs pointed at it. Jobs keep
using the old release until that deploy. See the
[developer guide](docs/developer-guide.md) for the full walkthrough.

**Promote to the next environment.** Copy the exact bytes, then deploy that environment's
target with the same release id. Nothing is rebuilt.

```bash
bash tools/offline-wheelhouse/scripts/promote.sh $RID py312 \
  /Volumes/<dev_catalog>/<schema>/packages /Volumes/<prod_catalog>/<schema>/packages
databricks bundle deploy -t prod --var release_id=$RID       # your bundle's prod target
```

Promoting across workspaces: set `SRC_PROFILE` and `DST_PROFILE`.

**Roll back.** Releases are never deleted or overwritten, so the previous one is still there.
For an immediate rollback, redeploy with the previous id:

```bash
databricks bundle deploy --var release_id=<previous_release_id> ...
```

To make it stick, also revert the `uv.lock` commit. As long as `targets.json` is unchanged,
the reverted lock has the same release id, so CI redeploys the existing release.

**See which release a job uses**

```bash
databricks jobs get <job_id> -o json | grep -o 'releases/[0-9a-f]\{16\}' | sort -u
```

**Clean up old releases.** Delete releases that no deployed job uses, and keep at least the
previous one for rollback:

```bash
databricks fs ls dbfs:/Volumes/<catalog>/<schema>/packages/releases
databricks fs rm -r dbfs:/Volumes/<catalog>/<schema>/packages/releases/<release_id>
```

**Troubleshooting**

| Message | Where | Cause and fix |
|---|---|---|
| ``The lockfile at `uv.lock` needs to be updated`` | build | `pyproject.toml` changed without re-locking. Run `uv lock` and commit both files. |
| `<package>==<version>: no wheel for CPython 3.12 on linux/aarch64` | build | That package ships no wheel for one of your targets. Pick a version that does, or build the wheel once and publish it to your mirror. Don't drop aarch64: serverless runs on it. |
| `HASH MISMATCH <file>` | build | The mirror served different bytes than `uv.lock` records. Investigate the mirror; never edit `uv.lock` by hand. |
| `The library file does not exist`, or `Could not open requirements file` | job | The release id isn't published (`databricks fs ls` the releases folder), or, on classic only, classic compute can't read the Volume's storage (Part 2, step 5). |
| `No matching distribution found for <package>` | job | The job's runtime isn't covered by `targets.json` (for example a runtime with a different Python version). Add a target for it. |
| A package is installed at a different version than pinned | job | Databricks `%pip` keeps some core packages fixed. Pin the version the runtime ships, or keep the dependency set minimal. |

## Reference: what the build does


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

## Try it locally

To try the whole flow on a laptop before you have a mirror: a local Nexus stand-in, the
example project, and this accelerator's test job, which installs one release on every
compute type and verifies it. Prerequisites: Docker, Python ≥ 3.11 as `python3`, the
Databricks CLI (tested with v1.28.0), and a schema where you can create a Volume.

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
