# Test results

Everything below was run against real infrastructure:
- **Local mirror:** Sonatype Nexus 3.98.3 CE behind TLS from a private CA, anonymous
  access disabled, read-only CI user.
- **Workspaces:** a commercial AWS Databricks workspace and an AWS GovCloud Databricks
  workspace.
- **Release:** the same signed release (9 wheels for x86_64 + aarch64, including a C
  extension, a Rust extension and a package that only ships an sdist) was used
  everywhere. It was published to each workspace's Volume without rebuilding.

## Local (build and adversarial tests)

| Test | Result |
|---|---|
| Lock resolves only through the authenticated, TLS-trusted mirror | pass |
| Build: uv bootstrapped from the mirror (hash-checked), sdist built to a wheel, aarch64 wheels fetched, offline smoke install, SBOM, signed manifest | pass |
| Offline install with no network at all, from a different working directory (pip and uv) | pass |
| A live, authenticated index configured in the environment (control: it **does** install `six`) vs. `--no-index` in the file | file wins; index never contacted (pip and uv) |
| One byte flipped in a wheel | rejected by `verify_release` and by pip's hash check |
| Extra wheel planted in the wheelhouse | rejected |
| Wheel replaced and its hash in `manifest.json` updated to match | rejected: signature |
| Release copied to another path (promotion) | verifies and installs unchanged |
| `pyproject.toml` edited without re-locking | build fails at `uv lock --check`; nothing built |

The unit tests (`uv run pytest`, 21 tests) cover the same integrity properties without
Docker, plus a policy check that the committed lock never references public PyPI.

## Commercial AWS workspace

| Path | Arch | Result |
|---|---|---|
| Serverless env 4: job `environments[].spec.dependencies: ["-r …/requirements.txt"]` | x86_64 and aarch64 | pass, first attempt |
| Serverless env 5: same | x86_64 and aarch64 | pass, first attempt |
| Serverless notebook: `%pip install -r …/requirements.txt` + `restartPython()` | x86_64 and aarch64 | pass, first attempt |
| Classic DBR 16.4 LTS: `libraries: [{requirements: …/requirements.txt}]` | x86_64 | pass, first attempt |
| Promotion: byte copy to a second Volume, then the same matrix against it | x86_64 and aarch64 | pass |

Re-validated with this accelerator's final layout on the commercial workspace, first attempt:
serverless env 4, env 5 and notebook `%pip` (all scheduled on aarch64), and classic DBR 16.4 LTS (x86_64).
One deploy accidentally left out the public key. Every task then installed the packages but
refused the release (`FAIL signature: … release-signing.pub.pem`), so a missing key fails closed.

## AWS GovCloud workspace

| Path | Result |
|---|---|
| Serverless env 4 from the Volume | pass, first attempt (x86_64) |
| Serverless env 5 from the Volume | pass, first attempt (x86_64) |
| Serverless notebook `%pip` from the Volume (multi-cell, with `restartPython()`) | pass, first attempt |
| Classic DBR 16.4 LTS, cluster library from the **Volume** | **fail**: S3 AccessDenied on UC managed storage |
| Classic DBR 16.4 LTS, cluster library from **workspace files** (same signed bytes) | pass, first attempt |

Only x86_64 was scheduled for serverless on GovCloud during these runs, so aarch64
there is covered by the same wheelhouse but not observed.

## Findings that only showed up on live compute

1. **Serverless can run on aarch64.** With an x86_64-only wheelhouse, the first run of
   every *new* job failed on attempt 0 with
   `No matching distribution found for rpds-py` (compatible tags were
   `cp312-cp312-manylinux_2_39_aarch64`). The automatic retry landed on x86_64 and passed,
   which hides the problem. Shipping both arches fixed it, verified on new jobs.
   `scripts/summarize_run.py` therefore fails a run if any first attempt failed.
2. **Classic compute couldn't read UC managed storage on the GovCloud workspace.**
   `debug_classic_volume` showed Spark getting `java.nio.file.AccessDeniedException` from
   the metastore's S3 bucket. The `/Volumes` mount reports that 403 as
   `FileNotFoundError`, so the library installer's message ("file does not exist or the
   user does not have permission") points the wrong way. Serverless read the same path.
   That points at the classic data plane's network path to the bucket (S3 endpoint policy
   or bucket policy), not at UC grants or packaging, but it couldn't be confirmed without
   cloud-account access. The `classic_fallback` bundle target serves the same signed
   release from workspace files. Hashes and the signature still pin the bytes, so a
   modified copy is caught. The trade-off: anyone who can write that folder can *break*
   installs, though not swap code undetected.
3. **Public PyPI was reachable from every compute type** (`public_pypi_reachable: true`) on
   both workspaces. The release never uses it, but "never reaches PyPI" for all users
   needs network-level egress controls.
4. **Databricks `%pip` applies immutable constraints for core packages**
   (`-c /databricks/.core_packages/immutable-package-constraints.txt`). Pins that conflict
   with them fail. Here `jsonschema` matched the preinstalled version and pip left it in
   place.
5. **Serverless Python tasks report `sys.exit(0)` as a failed workload.** Raise only on
   failure.
6. **Wheels built from sdists aren't byte-reproducible** between builds, which is why
   releases are promoted by copying, never rebuilt.
