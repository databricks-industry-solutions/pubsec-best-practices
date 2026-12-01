# Python Offline Wheelhouse: air-gapped Python dependencies in UC Volumes

Install Python dependencies on Databricks **without any job reaching a package index at
runtime**, and **without the build ever reaching public PyPI**. Packages resolve only through
your private mirror (Sonatype Nexus here) and are locked with [`uv`](https://docs.astral.sh/uv/).
One script turns `uv.lock` into a release on a Unity Catalog Volume, and every compute type
installs from it.

The Python counterpart to [`r-airgap-install`](../r-airgap-install/).

**What you add to a pipeline repo:** one script (`offline_wheelhouse.py`; it uses Python,
pip, `uv` and the Databricks CLI, nothing else), one CI workflow, and one line per job that
points at the release.

| You get | Because |
|---|---|
| No index access when jobs start, on any compute type | `requirements.txt` itself starts with `--no-index` and `--find-links wheelhouse`, so every way of installing it is offline. |
| Exact, reviewed bytes | The build only downloads files recorded in `uv.lock` and checks each sha256; pip checks them again on every install. |
| x86_64 and aarch64 | Serverless does run on Graviton, so every release carries wheels for both and pip picks the right one. |
| Safe updates and instant rollback | Each lock gets its own release folder, which is never overwritten. Rolling back is redeploying with the previous release id. |
| The same bytes in every environment | Builds are reproducible: the same lock gives the same release id and the same files. |

**Scope:** every package must ship wheels for the targets (CPython 3.12, Linux x86_64 and
aarch64 by default). The build names any package that doesn't before anything is published.
**Trust model:** whoever can write the Volume controls what jobs install, so only CI gets
write access (setup step 2).

## How it works

```mermaid
flowchart LR
  pypi["Public PyPI"] -->|"proxied"| nexus["Nexus mirror"]

  subgraph build["Build side: inside your network"]
    dev["Developer edits<br/>pyproject.toml"] -->|"uv lock"| lock["uv.lock in Git<br/>exact versions, wheel URLs, sha256"]
    lock --> ci["CI runner<br/>offline_wheelhouse.py build"]
  end

  nexus -->|"resolve"| lock
  nexus -->|"wheels for x86_64 + aarch64<br/>each hash-checked against uv.lock"| ci

  subgraph dbx["Databricks: installs never contact Nexus or PyPI"]
    vol[("UC Volume<br/>releases/release_id/py312/<br/>wheelhouse/ + requirements.txt")]
    vol --> sl["Serverless job<br/>environment: -r requirements.txt"]
    vol --> nb["Notebook<br/>%pip install -r requirements.txt"]
    vol --> cl["Classic job<br/>requirements library"]
  end

  ci -->|"offline_wheelhouse.py publish<br/>once per lock change"| vol
```

- **Nexus is only needed when the lock changes.** It's used to resolve `uv.lock` and to
  download wheels in CI. Jobs only read the Volume.
- **The release id is a hash of `uv.lock`** (and the targets), so a changed lock gets a new
  folder and the old one stays for rollback.
- **Not shown:** compute can still reach public PyPI unless egress is blocked (setup step 4).

## Getting started

A platform team does **Part 1** once per workspace. Each pipeline repo does **Part 2** once.
**Part 3** is everyday use. Every command below was run as written while building this
accelerator, except the GitHub workflow itself (its commands were run by hand) and the OIDC
setup.

### Part 1: One-time setup (platform team)

**1. A Python mirror.** A Nexus (or similar) PyPI proxy that your CI runner can reach, and a
read-only user for CI. A *proxy* fetches anything on PyPI on demand; for an allowlist, use
Nexus Firewall/IQ policies or a curated hosted repository.

**2. A Volume for releases, in a catalog with its own storage location.** On one GovCloud
workspace, classic clusters couldn't read a catalog that kept its data in the metastore's
shared root bucket ([docs/results.md](docs/results.md)). Check the catalog, then create the
schema and Volume:

```bash
databricks catalogs get <catalog> -o json | grep storage_root    # must not be empty
databricks schemas create <schema> <catalog>
databricks volumes create <catalog> <schema> packages MANAGED
```

Grant access. Only CI writes; jobs only read.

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

**3. A CI runner and identity.** A self-hosted runner inside your network that can reach
Nexus and the workspace, with `python3` ≥ 3.11 and pip, and a CA bundle that includes your
internal root (`SSL_CERT_FILE`). A Databricks service principal for CI with the grants above
and permission to deploy bundles, authenticated from GitHub with OIDC workload identity
federation instead of a stored token.

**4. Egress controls (recommended).** Releases never use public PyPI, but a user's own
`%pip install foo` would, and public PyPI was reachable from every compute type tested. Block
it with serverless network policies and classic VPC egress rules, and set the workspace's
default Python package repository to your mirror.

### Part 2: Add it to a pipeline repo (once per repo)

The end state:

```
my-pipeline/
├── pyproject.toml                        # your dependencies + the Nexus index (you edit this)
├── uv.lock                               # generated by uv (commit it)
├── databricks.yml                        # your jobs, pointed at the release
├── src/                                  # your pipeline code (unchanged)
├── tools/offline_wheelhouse.py           # copied from this accelerator
└── .github/workflows/offline-wheelhouse.yml
```

**1. Copy two files** from this accelerator:

```bash
ACC=<path to>/solution-accelerators/python-offline-wheelhouse
mkdir -p tools .github/workflows
cp "$ACC/offline_wheelhouse.py" tools/
cp "$ACC/ci/offline-wheelhouse.yml" .github/workflows/
echo "out/" >> .gitignore        # build output: never commit it or sync it to the workspace
```

**2. Declare your dependencies** in `pyproject.toml` at the repo root, then run `uv lock` and
commit both files:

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

**3. Point your jobs at the release.** Add these variables to `databricks.yml` and reference
`requirements.txt` from every task that needs the packages:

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

In a notebook, run `%pip install -r <release_dir>/requirements.txt` in the first cell and
`dbutils.library.restartPython()` in the next. Don't add `--index-url`, `--extra-index-url`
or individual wheels anywhere. Your code just imports the packages; it never calls `pip` or
`uv`.

**4. Configure the CI workflow.** On each pull request it builds the release. On merge to
`main` it builds, publishes (a no-op if that lock is already published), and deploys your
bundle with `--var release_id=<id>`. Set:

| Kind | Name | Value |
|---|---|---|
| Secret | `NEXUS_USER`, `NEXUS_PASSWORD` | the read-only Nexus user |
| Variable | `NEXUS_SIMPLE_URL` | e.g. `https://nexus.example.internal/repository/pypi-proxy/simple/` |
| Variable | `DATABRICKS_HOST`, `DATABRICKS_SP_CLIENT_ID` | workspace URL and the CI service principal |
| Variable | `CATALOG`, `SCHEMA` | where the `packages` Volume lives |
| Environment | `dev` | add required reviewers to gate publishing |
| Runner label | `mirror-net` | on your self-hosted runner |

Replace the "Scan the SBOM" step with your vulnerability scanner.

**5. Ship the first release.** Merge a pull request with steps 1 to 4. By hand, from a machine
that can reach Nexus and the workspace:

```bash
export UV_INDEX_NEXUS_USERNAME=<user> UV_INDEX_NEXUS_PASSWORD=<password>
export SSL_CERT_FILE=<ca-bundle.pem>                 # if Nexus uses an internal CA
release_dir=$(python3 tools/offline_wheelhouse.py build)
python3 tools/offline_wheelhouse.py publish "$release_dir" /Volumes/<catalog>/<schema>/packages
RID=$(python3 tools/offline_wheelhouse.py id)
databricks bundle deploy --var catalog=<catalog> --var schema=<schema> --var release_id=$RID
databricks bundle run my_pipeline --var catalog=<catalog> --var schema=<schema> --var release_id=$RID
```

### Part 3: Day to day

**Change dependencies**

```bash
uv add 'pyyaml==6.0.2'                   # add (updates pyproject.toml and uv.lock)
uv add 'requests==2.32.4'                # move a pin
uv lock --upgrade-package requests       # upgrade one package within its constraint
uv remove pyyaml                         # remove
uv add --group dev pytest                # test-only tools: never shipped in the release
uv sync && uv run pytest                 # test against the locked versions
```

Commit `pyproject.toml` and `uv.lock` together and open a pull request. Merging publishes a new
release and deploys your jobs pointed at it; until then they keep the old one. See the
[developer guide](docs/developer-guide.md) for the full walkthrough.

**Promote to another environment.** Deploy the same commit there: that environment's CI builds
the same release id with the same bytes and publishes it to that environment's Volume. By hand,
`build` then `publish` to the other Volume, and `databricks bundle deploy -t <target>` with the
same `release_id`.

**Roll back.** Releases are never overwritten, so the previous one is still there:

```bash
databricks bundle deploy --var release_id=<previous_release_id> ...
```

To make it stick, also revert the `uv.lock` commit; the reverted lock has the same release id.

**See which release a job uses**

```bash
databricks jobs get <job_id> -o json | grep -o 'releases/[0-9a-f]\{16\}' | sort -u
```

**Clean up old releases.** Delete releases no deployed job uses, keeping the previous one for
rollback:

```bash
databricks fs ls dbfs:/Volumes/<catalog>/<schema>/packages/releases
databricks fs rm -r dbfs:/Volumes/<catalog>/<schema>/packages/releases/<release_id>
```

**Troubleshooting**

| Message | Where | Cause and fix |
|---|---|---|
| ``The lockfile at `uv.lock` needs to be updated`` | build | `pyproject.toml` changed without re-locking. Run `uv lock` and commit both files. |
| `<package>==<version>: no wheel for CPython 3.12 on linux/aarch64` | build | That package ships no wheel for a target. Pick a version that does, or build the wheel and publish it to your mirror. Don't drop aarch64: serverless runs on it. |
| `HASH MISMATCH <file>` | build | The mirror served different bytes than `uv.lock` records. Investigate the mirror; never edit `uv.lock` by hand. |
| `build needs a working 'packaging' library` | build | The runner's Python has a broken distro copy of `packaging`. Run `python3 -m pip install packaging`. |
| `The library file does not exist`, or `Could not open requirements file` | job | The release id isn't published (`databricks fs ls` the releases folder), or, on classic only, classic compute can't read the Volume's storage: run the `debug_classic_volume` task (see "Testing this accelerator") and use a catalog with its own storage location. |
| `No matching distribution found for <package>` | job | The job's runtime doesn't run Python 3.12, the version releases are built for (serverless env 4 and 5, DBR 16.4 and 17.3 LTS do). Use one of those runtimes. |
| A package is installed at a different version than pinned | job | Databricks `%pip` keeps some core packages fixed. Pin the version the runtime ships, or keep the dependency set minimal. |

## Reference

```
python3 offline_wheelhouse.py id      [--project DIR]
python3 offline_wheelhouse.py build   [--project DIR] [--out DIR] [--python 3.12] [--arch ARCH]... [--max-glibc 2.39]
python3 offline_wheelhouse.py verify  RELEASE_DIR
python3 offline_wheelhouse.py publish RELEASE_DIR /Volumes/<catalog>/<schema>/<volume>
```

`build`:
1. `uv export --locked`: fails if `uv.lock` doesn't match `pyproject.toml`.
2. For each package a Linux target needs (environment markers are evaluated per architecture,
   so macOS-only dependencies drop out), picks the compatible wheels listed in `uv.lock`
   (wheel tags from the standard `packaging` library), downloads them and checks each sha256.
3. Writes `requirements.txt`: `--no-index`, `--find-links wheelhouse`, then the exported pins
   and hashes. Writes a CycloneDX SBOM with `uv export`.
4. Proves the set installs offline on each architecture with `pip install --dry-run`.
5. Runs `verify`: every wheel pinned, every pin has a wheel, nothing extra.

`publish` uploads to `releases/<release_id>/py312/`, never overwrites, uploads
`requirements.txt` last, then downloads the copy and runs `verify` on it. A release:

```
releases/f791b2fc63e82431/py312/
├── requirements.txt    # --no-index / --find-links wheelhouse / name==ver ; marker --hash=…
├── wheelhouse/*.whl    # x86_64 + aarch64 wheels for compiled packages, one wheel for pure ones
└── sbom.cdx.json
```

## Testing this accelerator

Adopters don't need anything below. It's how this accelerator is tested:

| Path | What it is |
|---|---|
| `tests/` | `uv run pytest`: unit tests of the build and checks against a fake `uv.lock` (no Docker or network). Run by this repo's CI. |
| `testing/integration/` | Offline install with pip and uv, `--no-index` beating a live authenticated index, tamper checks, stale-lock detection. Needs Docker and the local Nexus. |
| `testing/local-nexus/` | A local stand-in mirror (Nexus 3 behind TLS from a private CA), and `run.sh` to run commands on a "build host" that can reach it. |
| `databricks.yml`, `testing/runtime_matrix.job.yml`, `testing/checks/` | A test job that installs one release on serverless env 4 and 5, a notebook and classic, checks versions and imports, and includes the `debug_classic_volume` diagnostic. |
| `example-project/` | The dependency set used by all of the above. |

Run it end to end (Docker, Python ≥ 3.11 as `python3`, Databricks CLI, a schema you can use):

```bash
cd solution-accelerators/python-offline-wheelhouse
# Nexus CE returns 403 on downloads until its EULA is accepted. Review
# https://links.sonatype.com/products/nxrm/ce-eula, then opt in explicitly:
ACCEPT_NEXUS_EULA=yes bash testing/local-nexus/up.sh    # UPSTREAM=<mirror> if pypi.org is blocked

bash testing/local-nexus/run.sh python3 offline_wheelhouse.py build --project example-project
RID=$(python3 offline_wheelhouse.py id --project example-project)
bash testing/integration/test_release.sh out/$RID/py312
bash testing/integration/test_stale_lock.sh

export DATABRICKS_CONFIG_PROFILE=<profile> BUNDLE_VAR_catalog=<catalog> BUNDLE_VAR_schema=<schema>
python3 offline_wheelhouse.py publish out/$RID/py312 /Volumes/$BUNDLE_VAR_catalog/$BUNDLE_VAR_schema/packages
databricks bundle deploy --var release_id=$RID
databricks bundle run runtime_matrix --var release_id=$RID
python3 testing/summarize_run.py dev $RID     # non-zero on any failed OR retried attempt
bash testing/local-nexus/down.sh
```

`summarize_run.py` fails a run if any first attempt failed, even when the retry passed:
automatic retries hid an aarch64 problem in testing. Results are in
[docs/results.md](docs/results.md), and [docs/pitfalls.md](docs/pitfalls.md) lists failure
modes this design avoids.

## Not covered

Packages that ship only source distributions (see Scope), standard (shared) access mode
clusters (Volume library paths must be on the metastore artifact allowlist), Lakeflow
pipeline environments, Model Serving, aarch64 *classic* clusters (expected to work with the
same wheelhouse, but untested), and egress enforcement itself.
