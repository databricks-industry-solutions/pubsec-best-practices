# Test results

Everything below was run against real infrastructure:
- **Local mirror:** Sonatype Nexus 3.98.3 CE behind TLS from a private CA, anonymous access
  disabled, read-only CI user.
- **Workspaces:** a commercial AWS Databricks workspace and an AWS GovCloud Databricks
  workspace.
- **Release:** one release, `94c5f11684781b17`, built from `example-project/uv.lock`: 11 wheels
  for 8 packages, including a C extension (`simplejson`) and a Rust extension (`rpds-py`), for
  x86_64 and aarch64. It was published unchanged to each workspace's Volume and checked after
  every copy.

## Local (build and integration tests)

| Test | Result |
|---|---|
| Lock resolves only through the authenticated, TLS-trusted mirror | pass |
| Build from `uv.lock`: wheels downloaded and hash-checked, offline resolution proven for x86_64 and aarch64, SBOM, consistency check | pass |
| Build refuses a package that only ships an sdist (`docopt`), naming it, before anything is published | pass |
| Build with a lock that also targets macOS: release still Linux-only | pass |
| Offline install with no network at all, from a different working directory (pip and uv) | pass |
| A live, authenticated index configured in the environment (control: it **does** install `six`) vs. `--no-index` in the file | file wins; index never contacted |
| One byte flipped in a wheel | rejected by pip's hash check |
| Stray wheel planted in the wheelhouse | rejected by `verify_release` |
| Release copied to another path (promotion) | installs unchanged |
| `pyproject.toml` edited without re-locking | build fails at `uv export --locked`; nothing built |
| Volume writer replaces a wheel **and** its hash in `requirements.txt` | **installs**: the documented trust boundary (see README) |
| Warm pip cache on persistent storage, Nexus down | install fails: pip revalidates the index on every install, so a cache can't replace the wheelhouse |

`uv run pytest` (36 unit tests) covers the build's wheel selection and the release checks
without Docker or a network.

## Commercial AWS workspace

| Path | Arch | Result |
|---|---|---|
| Serverless env 4: job `environments[].spec.dependencies: ["-r …/requirements.txt"]` | aarch64 | pass, first attempt |
| Serverless env 5: same | aarch64 | pass, first attempt |
| Serverless notebook: `%pip install -r …/requirements.txt` + `restartPython()` | x86_64 | pass, first attempt |
| Classic DBR 16.4 LTS: `libraries: [{requirements: …/requirements.txt}]` from the Volume | x86_64 | pass, first attempt |
| Promotion: byte copy to a second Volume, checked on arrival | n/a | pass |

In this run, serverless env 4 and 5 landed on aarch64 and the notebook on x86_64. Earlier
iterations installed the same wheel files (with a differently generated `requirements.txt`) on
both arches for every serverless path on this workspace.

## AWS GovCloud workspace

| Path | Arch | Result |
|---|---|---|
| Serverless env 4 from the Volume | x86_64 | pass, first attempt |
| Serverless env 5 from the Volume | x86_64 | pass, first attempt |
| Serverless notebook `%pip` from the Volume | x86_64 | pass, first attempt |
| Classic DBR 16.4 LTS, cluster library from a Volume in a catalog **with its own storage location** (the workspace's default catalog) | x86_64 | pass, first attempt |
| Classic DBR 16.4 LTS, cluster library from a Volume in a catalog **without** its own storage location (data in the metastore's root bucket) | x86_64 | **fails**: S3 AccessDenied (see finding 2) |
| Classic DBR 16.4 LTS, cluster library from **workspace files** (`classic_fallback` target, same release bytes) | x86_64 | pass, first attempt |

Serverless rows used the catalog without its own storage location, so serverless reads it fine.

Only x86_64 was scheduled for serverless on GovCloud during these runs. aarch64 is covered by
the same wheelhouse but wasn't observed there.

## Findings that only showed up on live compute

1. **Serverless can run on aarch64.** With an x86_64-only wheelhouse (an earlier iteration of
   this accelerator), the first run of every *new* job failed on attempt 0 with
   `No matching distribution found for rpds-py` (compatible tags were
   `cp312-cp312-manylinux_2_39_aarch64`). The automatic retry landed on x86_64 and passed,
   which hides the problem. Shipping both arches fixed it. `scripts/summarize_run.py` fails a
   run if any first attempt failed.
2. **On the GovCloud workspace, classic compute couldn't read one storage bucket.** A
   catalog with no storage location of its own keeps its data in the metastore's root
   bucket, which on this metastore is shared with other workspaces. Classic clusters got
   `java.nio.file.AccessDeniedException` from S3 on that bucket every time
   (`debug_classic_volume`). The same release in a Volume of the workspace's default
   catalog, which has its own bucket, installed on classic on the first attempt, and every
   diagnostic check passed. Serverless read both. The Unity Catalog grants were the same in
   both cases, so this points at the classic network's access to the shared bucket (an S3
   endpoint policy or bucket policy), not at Unity Catalog or packaging. That couldn't be
   confirmed without cloud-account access.

   Two traps for anyone debugging this: the `/Volumes` mount reports the 403 as
   `FileNotFoundError`, so the library installer says the file "does not exist", and listing
   `/Volumes` still works because it only reads catalog metadata. **Put the packages Volume
   in a catalog with its own storage location, and run `debug_classic_volume` before relying
   on it from classic.** The `classic_fallback` target (workspace files) is a last resort;
   restrict write access to that folder like the Volume.
3. **Public PyPI was reachable from every compute type** (`public_pypi_reachable: true`) on
   both workspaces. The release never uses it, but "never reaches PyPI" for all users needs
   network-level egress controls.
4. **Databricks `%pip` applies immutable constraints for core packages**
   (`-c /databricks/.core_packages/immutable-package-constraints.txt`). Pins that conflict with
   them fail. Here `jsonschema` matched the preinstalled version and pip left it in place.
5. **Serverless Python tasks report `sys.exit(0)` as a failed workload.** Raise only on
   failure.
6. **Environment dependencies install before task code runs.** In an earlier iteration that
   verified a signature inside the task, a broken check still came *after* the packages were
   installed. That's why this design relies on Volume write permissions rather than a
   post-install signature check.
