# Pitfalls: pinning Python dependencies for air-gapped Databricks

Common designs for "lock with uv, mirror through Nexus, install from a UC Volume"
look right on paper and fail in practice. Each item below is something this
accelerator was built to avoid.

Each item is labeled:
- **Verified**: reproduced or checked while building this accelerator.
- **Unverified**: believed true but not tested here; confirm for your environment.

## The build doesn't run

1. **`uv pip download` doesn't exist** (Verified, uv 0.13.5). `uv pip` has `compile`,
   `sync`, `install` and similar subcommands, but no `download`. You don't need one:
   `uv.lock` records every wheel's URL and sha256, so this accelerator downloads exactly
   those files (`offline_wheelhouse.py build`).
2. **Wrong uv credential variables** (Verified). uv has no `UV_HTTP_AUTH_*`. Name the
   index and use `UV_INDEX_<NAME>_USERNAME` / `UV_INDEX_<NAME>_PASSWORD` (the name upper-cased,
   with `-` and `.` turned into `_`), or netrc. The build sends them only to that index's host,
   and not on a redirect to another host (for example a mirror that redirects to S3).
3. **`uv export` emits the project itself** (Verified). Without `--no-emit-project` you get
   a `.` line. With hashes on (the default), pip refuses it in hash-checking mode. Without
   hashes, it installs whatever `.` is in the job's working directory.
4. **pip refuses a plain-HTTP index** (Verified). The mirror must be served over HTTPS.
   With a private CA, both pip (certifi) and uv (bundled roots) must be pointed at a CA
   bundle explicitly.
5. **Nexus Community Edition ≥ 3.77 returns 403 on every download until its EULA is accepted**
   (Verified). The index pages load, which hides it.
6. **GitHub-hosted runners can't reach an on-prem mirror or a workspace behind IP access
   lists or PrivateLink.** Use a self-hosted runner inside the network. Also, `setup-uv`
   downloads uv from github.com. The CI template installs the pinned uv version
   from the mirror instead.

## Installs quietly use an index anyway

7. **`--no-index` on the command line doesn't protect every consumer** (Verified). Job
   `libraries: [{requirements: …}]` and serverless environment `dependencies` take only a
   path. Put `--no-index` and `--find-links` *inside* the requirements file. Tested: with a
   live, authenticated, trusted index configured in the environment, file-level
   `--no-index` still wins for both pip and uv, and the index is never contacted.
8. **Listing individual top-level wheels** in an environment's dependencies leaves every
   transitive dependency to the default index.
9. **`--editable <project>` or installing the project** resolves its dependencies from an
   index at runtime.
10. **Public PyPI was reachable from every compute type tested** (Verified). Packaging
    controls the blessed install path only. A user's `%pip install foo` still works unless
    egress is blocked (serverless network policies, classic VPC rules) and the workspace
    default package repository points at the mirror.
11. **Model Serving** builds its environment by installing packages when the endpoint is
    created, so a model logged with only a lock file still needs index access at serve
    time (Unverified here). Log the wheels as model artifacts or configure a private index
    for serving.

## Wrong wheels for the runtime

12. **Serverless can run on aarch64 (Graviton)** (Verified). An x86_64-only wheelhouse
    failed the first run of new jobs with `No matching distribution found` for compiled
    packages. The automatic retry happened to land on x86_64 and passed, hiding the
    problem. Ship both arches, and treat a failed first attempt as a failure.
13. **Hard-coded Python version.** Serverless environments 4 and 5 run Python 3.12. Build
    one release per Python minor you run.
14. **A single platform tag** (for example `manylinux2014_x86_64`) misses packages that
    only publish newer `manylinux_2_28` wheels. Select wheels by the full manylinux range
    up to the glibc of the OLDEST runtime you target (`--max-glibc`, default 2.39). A
    `manylinux_2_39` wheel won't install on a runtime with glibc 2.35.
15. **sdist-only packages** need a build backend. At runtime there's no index to fetch one
    from. This accelerator refuses them at build time and names them (Verified with
    `docopt`). If you build them yourself, pin and hash-check the build backend too:
    `pip wheel` with default build isolation fetches setuptools from the index without
    hash checks.
16. **`pip download --platform` evaluates environment markers against the interpreter it
    runs on**, not the target. Building from `uv.lock` avoids this: markers are evaluated
    for each Linux target explicitly.
17. **Preinstalled runtime packages win** (Verified). Databricks `%pip` adds
    `-c …/immutable-package-constraints.txt`, so a pin that conflicts with a core package
    fails. Keep the dependency set minimal, or constrain resolution to the runtime's
    published versions.

## The lock isn't the source of truth

18. **CI that runs `uv lock`** can rewrite the committed lock and build from something
    that isn't in git. Use `uv lock --check` and fail on drift (Verified by
    `testing/integration/test_stale_lock.sh`).
19. **Unpinned uv.** Lock output depends on the uv version. Pin it
    (`tool.uv.required-version`) and install it hash-checked.

## Publishing and promotion

20. **In-place overwrite on the Volume.** A job starting mid-upload sees new pins with old
    wheels, and there's no rollback. Use immutable, content-addressed directories, and
    upload `requirements.txt` (the file jobs reference) last, so its presence means the
    release is complete.
21. **Stale wheels left in a shared wheelhouse** are a substitution vector, because
    `--find-links` sees them. Verify the exact file set, not just hashes of expected files.
22. **Rebuilding per environment can break "what you tested is what runs."** Wheels built
    from sdists aren't byte-identical between builds (Verified). Building only from wheels
    pinned by hash in `uv.lock` avoids this: two builds of the same lock gave identical
    wheels and `requirements.txt` (Verified), and a mirror that changed a file fails the
    build instead of changing it silently.
23. **Unrestricted triggers.** A push from any branch can overwrite shared Volumes.
    Publish from `main` only, behind an approval gate, and serialize publishes with a
    concurrency group.

## Integrity and governance

24. **A Nexus proxy isn't an allowlist.** It fetches anything on PyPI on demand. Curation
    needs repository firewall policies or a curated hosted repository.
25. **Hashes next to the files don't stop someone who can write the files** (Verified).
    `requirements.txt` lives on the same Volume as the wheels, so a Volume writer can
    replace a wheel and its hash together, and the modified code installs. Restrict
    `WRITE VOLUME` to the CI service principal. Signing doesn't change this as much as it
    seems: on serverless, environment dependencies install before any task code runs, so
    a signature check in the task detects tampering only after the install.
26. **Long-lived tokens in CI.** Use GitHub OIDC workload identity federation to a
    Databricks service principal.
27. **Unpinned CI actions.** Pin third-party actions by full commit SHA.
28. **No SBOM or vulnerability gate.** `uv export --format cyclonedx1.5` produces one
    straight from the lock.
29. **Standard (shared) access mode clusters** require library paths on the metastore
    artifact allowlist (Unverified here).

## Databricks-specific surprises

30. **Classic compute may not reach every storage bucket** (Verified on one workspace).
    Classic clusters got S3 `AccessDenied` on a catalog stored in the metastore's shared
    root bucket, while a catalog with its own storage location worked, and serverless read
    both. The `/Volumes` mount reports the denial as `FileNotFoundError`, so the library
    installer says the file "does not exist". Keep the packages Volume in a catalog with its
    own storage location, and check classic access with the `debug_classic_volume` task
    before relying on it.
31. **Serverless Python tasks treat `sys.exit(0)` as a failure** (Verified). Raise only on
    failure.
32. **`databricks fs ls <file>`** errors with "not a directory" (Verified, CLI v1.28.0).
    List the parent directory instead.
