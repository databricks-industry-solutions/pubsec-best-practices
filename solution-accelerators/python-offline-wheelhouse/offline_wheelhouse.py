#!/usr/bin/env python3
"""Build, check and publish an offline Python release for Databricks, from uv.lock.

Copy this one file into your pipeline repo (for example tools/offline_wheelhouse.py).

  python3 offline_wheelhouse.py id      [--project DIR] [--write FILE | --check FILE]
  python3 offline_wheelhouse.py build   [--project DIR] [--out DIR]
  python3 offline_wheelhouse.py verify  RELEASE_DIR
  python3 offline_wheelhouse.py publish RELEASE_DIR /Volumes/<catalog>/<schema>/<volume>
  python3 offline_wheelhouse.py ensure  --volume /Volumes/<catalog>/<schema>/<volume> [--expect ID]

id       Prints the release id for uv.lock. --write FILE writes it as a bundle variables
         file (release.yml) to commit next to uv.lock; --check FILE fails if it's stale.

build    Runs `uv export --locked` (fails if uv.lock is stale), downloads every wheel a
         CPython Linux runtime needs on each target architecture, checks each against
         the sha256 in uv.lock, and writes OUT/<release_id>/py3XX/: wheelhouse/,
         requirements.txt (starting with --no-index and --find-links wheelhouse) and an
         SBOM. Then proves the set installs offline on every architecture. A package
         with no compatible wheel fails the build, named. Prints the release directory.
         The same lock always gives the same release id and the same bytes.
publish  Copies a release to VOLUME/releases/<release_id>/py3XX/: with plain file copies
         when /Volumes is mounted (on Databricks), otherwise with the Databricks CLI.
         Never overwrites. requirements.txt goes last, so jobs never see a partial
         release. The published copy is checked.
ensure   For a pipeline's first task: if the release for uv.lock is on the Volume, check it
         and exit; otherwise build and publish it. --expect fails fast if the committed
         release id doesn't match uv.lock. --secret-scope reads mirror credentials from a
         Databricks secret scope (keys: username, password); --ca-file trusts an internal CA.
verify   Checks a release is complete and consistent. This catches corruption and
         partial copies; it is not authentication (restrict who can write the Volume).

Needs python3 >= 3.11 with pip >= 22.2, uv (the version pinned in pyproject.toml), and,
for publish, the Databricks CLI. Mirror credentials: UV_INDEX_<NAME>_USERNAME and
UV_INDEX_<NAME>_PASSWORD, the same variables uv uses (sent only to that index's host),
or netrc. Internal CA: SSL_CERT_FILE.
"""

from __future__ import annotations

import sys

if sys.version_info < (3, 11):  # noqa: UP036 - a clear error on old build hosts
    sys.exit(f"offline_wheelhouse.py needs Python >= 3.11 (this is {sys.version.split()[0]})")

import argparse
import base64
import functools
import hashlib
import json
import netrc
import os
import pathlib
import re
import shutil
import subprocess
import tempfile
import tomllib
import urllib.parse
import urllib.request

BUILDER_VERSION = "5"  # bump when a change here changes the bytes of a release
DEFAULT_PYTHON = "3.12"  # serverless environments 4 and 5, DBR 16.4 and 17.3 LTS
DEFAULT_ARCHES = ("x86_64", "aarch64")  # serverless runs on both
DEFAULT_MAX_GLIBC = "2.39"  # OLDEST glibc among the target runtimes (wheels may need <= this)
HEADER = ["--no-index", "--find-links wheelhouse"]
REQ_START = re.compile(r"^([A-Za-z0-9][A-Za-z0-9._-]*)==([^\s;\\]+)\s*(?:;\s*([^\\]+?))?\s*\\?$")
# `name @ git+https://...`, `name @ https://...whl` or `name @ file://...`, optional marker
REQ_DIRECT = re.compile(r"^([A-Za-z0-9][A-Za-z0-9._-]*)\s*@\s*(\S+)(?:\s+;\s*([^\\]+?))?\s*\\?$")


def log(msg: str) -> None:
    print(msg, file=sys.stderr, flush=True)


@functools.cache
def packaging():
    """The `packaging` library, loaded only by `build` (id, verify and publish don't need it)."""
    try:
        from packaging import markers, tags, utils
    except Exception:  # noqa: BLE001 - missing, or a broken distro copy
        try:
            from pip._vendor.packaging import markers, tags, utils
        except Exception as e:  # noqa: BLE001
            raise SystemExit(
                "build needs a working 'packaging' library: python3 -m pip install packaging"
            ) from e
    return markers, tags, utils


def marker(expr: str):
    return packaging()[0].Marker(expr)


def normalize(name: str) -> str:
    return re.sub(r"[-_.]+", "-", name).lower()


def glibc_minor(value: str) -> int:
    return int(re.split(r"[._]", value)[1])


# --- Which wheels a runtime can install -------------------------------------------


def platforms(arch: str, max_glibc: int) -> list[str]:
    tags = [f"manylinux_2_{m}_{arch}" for m in range(max_glibc, 4, -1)]
    legacy = {"manylinux2014": 17, "manylinux2010": 12, "manylinux1": 5}
    return tags + [f"{name}_{arch}" for name, v in legacy.items() if v <= max_glibc]


@functools.lru_cache
def supported_tags(minor: int, arch: str, max_glibc: int) -> frozenset:
    """Tags a CPython 3.<minor> manylinux runtime on <arch> accepts (standard library logic)."""
    tags, plats, py = packaging()[1], platforms(arch, max_glibc), (3, minor)
    return frozenset(tags.cpython_tags(py, abis=[f"cp3{minor}"], platforms=plats)) | frozenset(
        tags.compatible_tags(py, interpreter=f"cp3{minor}", platforms=plats)
    )


def compatible(filename: str, minor: int, arch: str, max_glibc: int) -> bool:
    try:
        tags = packaging()[2].parse_wheel_filename(filename)[3]
    except Exception:  # noqa: BLE001 - not a valid wheel name, so not installable
        return False
    return not tags.isdisjoint(supported_tags(minor, arch, max_glibc))


def linux_env(minor: int, arch: str) -> dict[str, str]:
    """Environment-marker values for a Databricks runtime (CPython on Linux)."""
    return {
        "implementation_name": "cpython",
        "implementation_version": f"3.{minor}.0",
        "os_name": "posix",
        "platform_machine": arch,
        "platform_python_implementation": "CPython",
        "platform_release": "",
        "platform_system": "Linux",
        "platform_version": "",
        "python_full_version": f"3.{minor}.0",
        "python_version": f"3.{minor}",
        "sys_platform": "linux",
    }


# --- Building a release ------------------------------------------------------------


def release_id(project: pathlib.Path, python: str, arches, max_glibc: str) -> str:
    """Content address: the same lock and targets always give the same id."""
    h = hashlib.sha256((project / "uv.lock").read_bytes())
    h.update(f"\0{python}\0{','.join(sorted(arches))}\0{max_glibc}\0{BUILDER_VERSION}".encode())
    return h.hexdigest()[:16]


def parse_export(text: str) -> list[dict]:
    """One entry per requirement in `uv export` output. Requirements that don't come from a
    package index (git, URL, path, editable, workspace members) get "version": None, so the
    build names them instead of silently leaving them out."""
    reqs = []
    for line in text.splitlines():
        if not line.strip() or line.startswith((" ", "#")):
            continue  # hashes, `# via` comments, blank lines
        if m := REQ_START.match(line):
            spec, version, mark = m.group(1), m.group(2), m.group(3)
        elif m := REQ_DIRECT.match(line):
            spec, version, mark = f"{m.group(1)} @ {m.group(2)}", None, m.group(3)
        else:  # `-e ./pkg`, `./pkg`, ...
            spec, version, mark = line.rstrip(" \\"), None, None
        name = normalize(m.group(1)) if m else spec
        reqs.append({"name": name, "spec": spec, "version": version, "marker": mark})
    return reqs


def env_name(index_name: str, key: str) -> str:
    """uv's variable for an index credential: UV_INDEX_<NAME>_<KEY>, with the name upper-cased
    and every non-alphanumeric character replaced by `_` ("internal-nexus" -> INTERNAL_NEXUS)."""
    return f"UV_INDEX_{re.sub(r'[^A-Z0-9]', '_', index_name.upper())}_{key}"


def index_url(project: pathlib.Path, index_name: str) -> str | None:
    """The URL of [[tool.uv.index]] `index_name` in pyproject.toml (or uv.toml)."""
    for path, keys in ((project / "pyproject.toml", ("tool", "uv")), (project / "uv.toml", ())):
        if not path.is_file():
            continue
        conf = tomllib.loads(path.read_text())
        for k in keys:
            conf = conf.get(k, {})
        for idx in conf.get("index", []):
            if idx.get("name") == index_name:
                return idx.get("url")
    return None


def origin(url: str) -> tuple:
    u = urllib.parse.urlsplit(url)
    return u.scheme, u.hostname, u.port


class SameOriginRedirects(urllib.request.HTTPRedirectHandler):
    """Credentials are set with add_unredirected_header, so urllib drops them on redirect.
    Put them back only when the redirect stays on the same scheme, host and port: a mirror
    that redirects to object storage (Artifactory/Nexus -> S3) must not receive them."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        new = super().redirect_request(req, fp, code, msg, headers, newurl)
        auth = req.unredirected_hdrs.get("Authorization")
        if new is not None and auth and origin(newurl) == origin(req.full_url):
            new.add_unredirected_header("Authorization", auth)
        return new


def credentials(url: str, index: tuple | None) -> tuple[str, str] | None:
    """(user, password) for `url`: the UV_INDEX_<NAME>_* variables if `url` is on the named
    index's host, else a netrc entry for its host."""
    if index:
        name, base = index
        user, pw = (
            os.environ.get(env_name(name, "USERNAME")),
            os.environ.get(env_name(name, "PASSWORD")),
        )
        if user and pw and base and origin(url) == origin(base):
            return user, pw
    host = urllib.parse.urlsplit(url).hostname
    try:
        entry = netrc.netrc(os.environ.get("NETRC")).authenticators(host) if host else None
    except (OSError, netrc.NetrcParseError):
        entry = None
    return (entry[0], entry[2]) if entry else None


def download(url: str, dest: pathlib.Path, algo: str, index: tuple | None = None) -> str:
    """Stream `url` to `dest` and return its hex digest (wheels can be hundreds of MB)."""
    req = urllib.request.Request(url)
    if creds := credentials(url, index):
        token = base64.b64encode(":".join(creds).encode()).decode()
        req.add_unredirected_header("Authorization", f"Basic {token}")
    h, part = hashlib.new(algo), dest.with_name(dest.name + ".part")
    opener = urllib.request.build_opener(SameOriginRedirects)
    with opener.open(req, timeout=120) as r, part.open("wb") as f:
        while chunk := r.read(1 << 20):
            h.update(chunk)
            f.write(chunk)
    part.replace(dest)
    return h.hexdigest()


def digest(path: pathlib.Path, algo: str = "sha256") -> str:
    with path.open("rb") as f:
        return hashlib.file_digest(f, algo).hexdigest()


def fetch_wheels(
    lock: pathlib.Path,
    export: str,
    out: pathlib.Path,
    minor: int,
    arches,
    max_glibc: int,
    index: tuple | None = None,
) -> dict:
    """Download the wheels each target needs into out/wheelhouse and write out/requirements.txt.
    `index` is (name, url) of the mirror: its UV_INDEX_<NAME>_* credentials go only to that host.

    requirements.txt pins each package with the hashes of exactly the wheels in the wheelhouse,
    so `verify` can tell a release is missing one architecture's wheel."""
    packages = {
        (normalize(p["name"]), p["version"]): p for p in tomllib.loads(lock.read_text())["package"]
    }  # keyed by version too: a forked lock has one entry per version of a package
    wheelhouse = out / "wheelhouse"
    wheelhouse.mkdir(parents=True, exist_ok=True)
    problems, lines, kept, files = [], [], 0, 0
    for req in parse_export(export):
        needed_on = [
            a
            for a in arches
            if req["marker"] is None or marker(req["marker"]).evaluate(linux_env(minor, a))
        ]
        if not needed_on:
            continue  # for example a macOS-only dependency
        label = req["spec"] if req["version"] is None else f"{req['spec']}=={req['version']}"
        if req["version"] is None:
            problems.append(
                f"{label}: not from a package index (git, URL, path or workspace dependency)"
            )
            continue
        pkg = packages.get((req["name"], req["version"]))
        if not pkg:
            problems.append(f"{label}: not in uv.lock (stale export?)")
            continue
        names = {
            w["url"]: urllib.parse.unquote(w["url"].rsplit("/", 1)[1])
            for w in pkg.get("wheels", [])
        }
        wheels = [
            w
            for w in pkg.get("wheels", [])
            if any(compatible(names[w["url"]], minor, a, max_glibc) for a in needed_on)
        ]
        for a in needed_on:
            if not any(compatible(names[w["url"]], minor, a, max_glibc) for w in wheels):
                problems.append(f"{label}: no wheel for CPython 3.{minor} on linux/{a}")
        if not wheels:
            continue
        hashes = []
        for w in wheels:
            dest = wheelhouse / names[w["url"]]
            algo, expected = w["hash"].split(":", 1)
            if algo != "sha256":
                problems.append(f"{label}: uv.lock records a {algo} hash, expected sha256")
                continue
            if not (dest.exists() and digest(dest) == expected):
                if download(w["url"], dest, algo, index) != expected:
                    dest.unlink()
                    raise SystemExit(
                        f"HASH MISMATCH {dest.name}: the mirror served different bytes than uv.lock records"
                    )
            hashes.append(expected)
            files += 1
        head = label + (f" ; {req['marker']}" if req["marker"] else "")
        lines += [f"{head} \\"] + [
            f"    --hash=sha256:{h}" + (" \\" if i < len(hashes) - 1 else "")
            for i, h in enumerate(hashes)
        ]
        kept += 1
    if problems:
        raise SystemExit(
            "Cannot build an offline release from binary wheels:\n  "
            + "\n  ".join(problems)
            + "\nPick a version that ships wheels for these targets, or build the wheel and"
            " publish it to your mirror, then depend on it by version."
        )
    (out / "requirements.txt").write_text("\n".join(HEADER + lines) + "\n")
    return {"packages": kept, "wheels": files}


def find_uv() -> str:
    """Prefer the uv installed next to this interpreter (for example by a job environment
    pinning `uv==<version>`) over whatever uv is on PATH."""
    sibling = pathlib.Path(sys.executable).parent / "uv"
    if sibling.is_file():
        return str(sibling)
    try:
        import uv  # the uv package from PyPI ships the binary

        return uv.find_uv_bin()
    except Exception:  # noqa: BLE001 - not installed as a package
        pass
    return shutil.which("uv") or sys.exit("needs uv (the version pinned in pyproject.toml)")


def check_lock(project: pathlib.Path, out: pathlib.Path) -> None:
    """Export the locked requirements; fails if uv.lock doesn't match pyproject.toml."""
    run(
        [
            find_uv(),
            "export",
            "--project",
            str(project),
            "--no-dev",
            "--no-emit-project",
            "-q",
            "--locked",
            "--no-header",
            "-o",
            str(out),
        ]
    )


def run(cmd: list[str]) -> None:
    rc = subprocess.run(cmd).returncode
    if rc != 0:
        raise SystemExit(f"failed ({rc}): {' '.join(cmd[:4])} ...")


def build(
    project: pathlib.Path,
    out_root: pathlib.Path,
    python: str,
    arches,
    max_glibc: str,
    index_name: str,
) -> pathlib.Path:
    uv = find_uv()
    minor, glibc = int(python.split(".")[1]), glibc_minor(max_glibc)
    rid, target = release_id(project, python, arches, max_glibc), f"py3{minor}"
    final = out_root / rid / target
    with tempfile.TemporaryDirectory() as t:
        tmp = pathlib.Path(t)
        locked = tmp / "locked.txt"
        export = [uv, "export", "--project", str(project), "--no-dev", "--no-emit-project", "-q"]
        check_lock(project, locked)  # a stale lock fails here
        if (final / "requirements.txt").is_file():
            log(f"release {rid} already built")
            return final
        log(f"== release {rid}: CPython {python}, linux/{'+'.join(arches)}, glibc <= 2.{glibc}")
        work = tmp / rid / target
        index = (index_name, index_url(project, index_name))
        res = fetch_wheels(
            project / "uv.lock", locked.read_text(), work, minor, arches, glibc, index
        )
        log(f"   {res['wheels']} wheels for {res['packages']} packages")
        run(export + ["--frozen", "--format", "cyclonedx1.5", "-o", str(work / "sbom.cdx.json")])
        for arch in arches:  # prove the whole set installs offline on each arch
            plat = [x for p in platforms(arch, glibc) for x in ("--platform", p)]
            run(
                [
                    sys.executable,
                    "-m",
                    "pip",
                    "install",
                    "-q",
                    "--disable-pip-version-check",
                    "--dry-run",
                    "--ignore-installed",
                    "--target",
                    str(tmp / f"dry-{arch}"),
                    "--only-binary=:all:",
                    "--implementation",
                    "cp",
                    "--python-version",
                    python,
                    *plat,
                    "-r",
                    str(work / "requirements.txt"),
                ]
            )
            log(f"   resolves offline on linux/{arch}")
        verify(work)
        if final.exists():
            shutil.rmtree(final)  # a partial earlier attempt
        final.mkdir(parents=True)
        for name in ("wheelhouse", "sbom.cdx.json", "requirements.txt"):  # requirements.txt last
            shutil.move(str(work / name), str(final / name))
    return final


# --- Checking a release ------------------------------------------------------------


def parse_requirements(text: str) -> dict:
    """{(name, version): {"hashes", "marker"}} from a release's requirements.txt. Keyed by
    version too: a forked lock can pin two versions of a package under different markers."""
    reqs, cur = {}, None
    for raw in text.splitlines():
        line = raw.strip().rstrip("\\").strip()
        if not line or line.startswith("#") or line in HEADER:
            continue
        if m := re.match(r"^([A-Za-z0-9][A-Za-z0-9._-]*)==([^\s;]+)\s*(?:;\s*(.+))?$", line):
            cur = reqs.setdefault(
                (normalize(m.group(1)), m.group(2)), {"hashes": set(), "marker": m.group(3)}
            )
        if cur is not None:
            cur["hashes"].update(re.findall(r"--hash=sha256:([0-9a-f]{64})", line))
    return reqs


def verify(release_dir) -> dict:
    d = pathlib.Path(release_dir)
    req_file = d / "requirements.txt"
    if not req_file.is_file():
        raise SystemExit("FAIL incomplete: requirements.txt missing (release not fully published)")
    text = req_file.read_text()
    if text.splitlines()[:2] != HEADER:
        raise SystemExit(f"FAIL header: requirements.txt must start with {HEADER}")
    files = {str(p.relative_to(d)) for p in d.rglob("*") if p.is_file()}
    extra = sorted(
        f
        for f in files
        if f not in ("requirements.txt", "sbom.cdx.json")
        and not re.fullmatch(r"wheelhouse/[^/]+\.whl", f)
    )
    if extra:
        raise SystemExit(f"FAIL unexpected files: {extra}")
    reqs, found = parse_requirements(text), set()
    for whl in sorted((d / "wheelhouse").glob("*.whl")):
        name, version = whl.name.split("-")[:2]
        req = reqs.get((normalize(name), version))
        if req is None:
            raise SystemExit(f"FAIL unpinned wheel: wheelhouse/{whl.name}")
        h = digest(whl)
        if h not in req["hashes"]:
            raise SystemExit(f"FAIL hash: wheelhouse/{whl.name} is not one of the pinned hashes")
        found.add(h)
    # The build pins exactly the wheels it downloaded, so every pinned hash needs its file:
    # a release that lost one architecture's wheel fails here, not at install time.
    missing = sorted({n for (n, _), r in reqs.items() if not r["hashes"] or r["hashes"] - found})
    if missing:
        raise SystemExit(f"FAIL missing wheels for: {missing}")
    return {
        "ok": True,
        "release_id": d.parent.name,
        "target": d.name,
        "packages": len(reqs),
        "wheels": len(list((d / "wheelhouse").glob("*.whl"))),
    }


# --- Publishing to a UC Volume ---------------------------------------------------


def databricks(*args: str, check: bool = True) -> subprocess.CompletedProcess:
    exe = shutil.which("databricks") or sys.exit("publish needs the Databricks CLI on PATH")
    r = subprocess.run([exe, *args], capture_output=True, text=True)
    if check and r.returncode != 0:
        raise SystemExit(f"databricks {' '.join(args[:2])} failed: {r.stderr.strip()[-600:]}")
    return r


def publish_local(src: pathlib.Path, dest: pathlib.Path) -> str:
    """Publish by plain file copies, for when /Volumes is mounted (on Databricks).

    Two runs may publish the same release at once. Builds are reproducible, so both have
    identical files. Each file is copied to a per-run staging directory next to the release
    and renamed into place, so a file is never truncated in place, and a run stops copying
    as soon as it sees the other run's requirements.txt (which is always written last)."""
    done = dest / "requirements.txt"
    if done.is_file():
        log(f"already published, never overwritten: {dest}")
    else:
        log(f"copying -> {dest}")
        (dest / "wheelhouse").mkdir(parents=True, exist_ok=True)
        staging = pathlib.Path(tempfile.mkdtemp(prefix=f".{dest.name}-staging-", dir=dest.parent))
        try:
            files = [*sorted((src / "wheelhouse").glob("*.whl")), src / "sbom.cdx.json"]
            for f in [*files, src / "requirements.txt"]:  # requirements.txt last
                if done.is_file():
                    break  # another run finished this release
                target = dest / f.relative_to(src)
                if f.is_file() and not (target.is_file() and digest(target) == digest(f)):
                    shutil.copyfile(f, staging / f.name)
                    os.replace(staging / f.name, target)
        finally:
            shutil.rmtree(staging, ignore_errors=True)
    verify(dest)
    log("checked the published copy")
    return str(dest)


def publish(src: pathlib.Path, volume: str) -> str:
    verify(src)
    rid, target = src.parent.name, src.name
    if pathlib.Path(volume).is_dir():  # /Volumes is mounted: we're on Databricks
        return publish_local(src, pathlib.Path(volume) / "releases" / rid / target)
    dest = f"dbfs:{volume.rstrip('/')}/releases/{rid}/{target}"
    listing = databricks("fs", "ls", dest, check=False)
    if listing.returncode == 0 and "requirements.txt" in listing.stdout.split():
        log(f"already published, never overwritten: {dest[5:]}")
    else:
        log(f"uploading -> {dest[5:]}")
        databricks("fs", "mkdir", f"{dest}/wheelhouse")
        for whl in sorted((src / "wheelhouse").glob("*.whl")):
            databricks("fs", "cp", "--overwrite", str(whl), f"{dest}/wheelhouse/{whl.name}")
        if (src / "sbom.cdx.json").is_file():
            databricks(
                "fs", "cp", "--overwrite", str(src / "sbom.cdx.json"), f"{dest}/sbom.cdx.json"
            )
        databricks("fs", "cp", str(src / "requirements.txt"), f"{dest}/requirements.txt")  # last
    with tempfile.TemporaryDirectory() as t:
        copy = pathlib.Path(t) / rid / target
        copy.parent.mkdir(parents=True)
        databricks("fs", "cp", "-r", dest, str(copy))
        verify(copy)
    log("checked the copy on the Volume")
    return dest[5:]


# --- Committed release id and the job-step path -----------------------------------

RELEASE_FILE = """# Generated from uv.lock by `python3 tools/offline_wheelhouse.py id --write {name}`.
# Commit it with uv.lock. Don't edit by hand.
variables:
  release_id:
    description: The offline release built from uv.lock
    default: {rid}
"""


def committed_id(path: pathlib.Path) -> str | None:
    m = (
        re.search(r"^\s*default:\s*([0-9a-f]{16})\s*$", path.read_text(), re.M)
        if path.is_file()
        else None
    )
    return m.group(1) if m else None


def ensure(
    project: pathlib.Path,
    volume: str,
    expect: str | None,
    python: str,
    arches,
    max_glibc: str,
    index_name: str,
    secret_scope: str | None,
    ca_file: str | None,
) -> str:
    rid = release_id(project, python, arches, max_glibc)
    if expect and expect != rid:
        raise SystemExit(
            f"FAIL stale release id: the bundle says {expect} but uv.lock gives {rid}. "
            "Run `python3 tools/offline_wheelhouse.py id --write release.yml` and commit it."
        )
    if ca_file:
        os.environ["SSL_CERT_FILE"] = os.environ["PIP_CERT"] = ca_file
    if secret_scope:
        from databricks.sdk.runtime import dbutils  # available on Databricks compute

        for key in ("username", "password"):
            os.environ.setdefault(
                env_name(index_name, key.upper()), dbutils.secrets.get(secret_scope, key)
            )
    dest = pathlib.Path(volume) / "releases" / rid / f"py3{python.split('.')[1]}"
    if (dest / "requirements.txt").is_file():
        with tempfile.TemporaryDirectory() as t:
            check_lock(project, pathlib.Path(t) / "locked.txt")  # pyproject.toml edited, lock not?
        verify(dest)
        log(f"release {rid} is already on the Volume")
        return str(dest)
    log(f"release {rid} is not on the Volume yet: building it")
    with tempfile.TemporaryDirectory() as t:
        return publish(
            build(project, pathlib.Path(t), python, arches, max_glibc, index_name), volume
        )


# --- Command line ------------------------------------------------------------------


def main(argv=None) -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = ap.add_subparsers(dest="cmd", required=True)
    targets = argparse.ArgumentParser(add_help=False)
    targets.add_argument(
        "--project", default=".", help="directory with pyproject.toml and uv.lock (default: .)"
    )
    targets.add_argument(
        "--python",
        default=DEFAULT_PYTHON,
        help=f"runtime Python version (default: {DEFAULT_PYTHON})",
    )
    targets.add_argument(
        "--arch",
        action="append",
        help="target architecture, repeatable (default: x86_64 and aarch64)",
    )
    targets.add_argument(
        "--max-glibc",
        default=DEFAULT_MAX_GLIBC,
        help=f"oldest glibc among the target runtimes; wheels needing a newer one are"
        f" rejected (default: {DEFAULT_MAX_GLIBC})",
    )
    i = sub.add_parser("id", parents=[targets], help="print the release id for the current lock")
    group = i.add_mutually_exclusive_group()
    group.add_argument(
        "--write", metavar="FILE", help="write it as a bundle variables file (release.yml)"
    )
    group.add_argument("--check", metavar="FILE", help="fail if FILE doesn't hold the current id")
    b = sub.add_parser("build", parents=[targets], help="build a release from uv.lock")
    b.add_argument("--out", default="out", help="output directory (default: out)")
    b.add_argument(
        "--index-name",
        default="nexus",
        help="index name in pyproject.toml, for credentials (default: nexus)",
    )
    v = sub.add_parser("verify", help="check a release directory")
    v.add_argument("release_dir")
    p = sub.add_parser("publish", help="publish a release to a UC Volume")
    p.add_argument("release_dir")
    p.add_argument("volume", help="/Volumes/<catalog>/<schema>/<volume>")
    e = sub.add_parser(
        "ensure", parents=[targets], help="job step: make sure the release is on the Volume"
    )
    e.add_argument("--volume", required=True, help="/Volumes/<catalog>/<schema>/<volume>")
    e.add_argument("--expect", help="the release id the bundle was deployed with; fail if stale")
    e.add_argument(
        "--index-name", default="nexus", help="index name in pyproject.toml (default: nexus)"
    )
    e.add_argument("--secret-scope", help="Databricks secret scope with keys username and password")
    e.add_argument(
        "--ca-file", help="CA bundle for the mirror's TLS (public roots + your internal CA)"
    )
    a = ap.parse_args(argv)

    if a.cmd in ("id", "build", "ensure"):
        project, arches = pathlib.Path(a.project).resolve(), a.arch or list(DEFAULT_ARCHES)
        if a.cmd == "id":
            rid = release_id(project, a.python, arches, a.max_glibc)
            if a.write:
                pathlib.Path(a.write).write_text(RELEASE_FILE.format(name=a.write, rid=rid))
                log(f"wrote release_id {rid} to {a.write}")
            elif a.check and committed_id(pathlib.Path(a.check)) != rid:
                raise SystemExit(
                    f"FAIL {a.check} is stale: uv.lock gives {rid}. "
                    f"Run `python3 tools/offline_wheelhouse.py id --write {a.check}` and commit it."
                )
            print(rid)
        elif a.cmd == "ensure":
            print(
                ensure(
                    project,
                    a.volume,
                    a.expect,
                    a.python,
                    arches,
                    a.max_glibc,
                    a.index_name,
                    a.secret_scope,
                    a.ca_file,
                )
            )
        else:
            print(
                build(
                    project,
                    pathlib.Path(a.out).resolve(),
                    a.python,
                    arches,
                    a.max_glibc,
                    a.index_name,
                )
            )
    elif a.cmd == "verify":
        print(json.dumps(verify(a.release_dir)))
    else:
        print(publish(pathlib.Path(a.release_dir).resolve(), a.volume))


if __name__ == "__main__":
    main()
