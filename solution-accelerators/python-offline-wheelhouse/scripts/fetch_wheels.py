"""Build a release's wheelhouse and requirements.txt straight from uv.lock.

uv.lock already records, for every locked package, the URL of each wheel on your
mirror and its sha256. This script reads it, keeps the wheels a target runtime can
use, downloads them, and checks every byte against the lock. No pip download,
no build container, no per-arch --platform flags: the build host's own Python and
architecture don't matter.

  fetch_wheels.py --lock uv.lock --export locked.txt --out <release_dir> \
                  --python 3.12 --arch x86_64 --arch aarch64 --max-glibc 2_39

Writes <release_dir>/wheelhouse/*.whl and <release_dir>/requirements.txt:
  --no-index                  <- every consumer is offline, whatever its pip config
  --find-links wheelhouse     <- relative to the file, so the release can be copied
  <uv export lines>           <- exact pins + the lock's hashes, minus packages that
                                 no target runtime needs (e.g. macOS-only)

A package with no compatible wheel for a target arch fails the build here, with
the package named, instead of failing later when a job starts.

Auth: UV_INDEX_<NAME>_USERNAME / _PASSWORD (default NAME=nexus), the same
variables uv uses. TLS: SSL_CERT_FILE, also the same as uv.
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import os
import pathlib
import re
import sys
import tomllib
import urllib.parse
import urllib.request

try:
    from packaging.markers import Marker
except ImportError:  # pip vendors packaging; every build host has pip
    from pip._vendor.packaging.markers import Marker

LEGACY_MANYLINUX = {"manylinux1": 5, "manylinux2010": 12, "manylinux2014": 17}
REQ_START = re.compile(r"^([A-Za-z0-9][A-Za-z0-9._-]*)==([^\s;\\]+)\s*(?:;\s*([^\\]+?))?\s*\\?$")


def normalize(name: str) -> str:
    return re.sub(r"[-_.]+", "-", name).lower()


def wheel_tags(filename: str) -> tuple[list[str], list[str], list[str]]:
    py, abi, plat = filename[:-4].split("-")[-3:]
    return py.split("."), abi.split("."), plat.split(".")


def compatible(filename: str, minor: int, arch: str, max_glibc: int) -> bool:
    """True if a CPython 3.<minor> manylinux runtime on <arch> can install this wheel."""
    pys, abis, plats = wheel_tags(filename)
    py_ok = False
    for py in pys:
        if py in ("py3", f"py3{minor}"):
            py_ok = py_ok or "none" in abis
        elif m := re.fullmatch(r"cp3(\d+)", py):
            v = int(m.group(1))
            if "abi3" in abis and v <= minor:
                py_ok = True
            elif v == minor and ({f"cp3{minor}", "none"} & set(abis)):
                py_ok = True
    if not py_ok:
        return False
    for plat in plats:
        if plat == "any":
            return True
        if not plat.endswith(f"_{arch}"):
            continue
        base = plat[: -len(arch) - 1]
        if LEGACY_MANYLINUX.get(base, 99) <= max_glibc:
            return True
        if (m := re.fullmatch(r"manylinux_2_(\d+)", base)) and int(m.group(1)) <= max_glibc:
            return True
    return False


def linux_env(minor: int, arch: str) -> dict[str, str]:
    """Marker environment for a Databricks runtime (CPython on Linux)."""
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


def parse_export(text: str) -> list[dict]:
    """Split `uv export` output into one block per requirement."""
    reqs, cur = [], None
    for line in text.splitlines():
        if m := REQ_START.match(line):
            cur = {
                "name": normalize(m.group(1)),
                "version": m.group(2),
                "marker": m.group(3),
                "lines": [line],
            }
            reqs.append(cur)
        elif cur is not None and line.startswith(" "):
            cur["lines"].append(line)
        else:
            cur = None
    return reqs


def needed_on(req: dict, minor: int, arch: str) -> bool:
    return req["marker"] is None or Marker(req["marker"]).evaluate(linux_env(minor, arch))


def download(url: str, index_name: str) -> bytes:
    headers = {}
    user = os.environ.get(f"UV_INDEX_{index_name.upper()}_USERNAME")
    pw = os.environ.get(f"UV_INDEX_{index_name.upper()}_PASSWORD")
    if user and pw:
        headers["Authorization"] = "Basic " + base64.b64encode(f"{user}:{pw}".encode()).decode()
    with urllib.request.urlopen(urllib.request.Request(url, headers=headers), timeout=120) as r:
        return r.read()


def build(
    lock: pathlib.Path,
    export: str,
    out: pathlib.Path,
    minor: int,
    arches: list[str],
    max_glibc: int,
    index_name: str = "nexus",
) -> dict:
    packages = {normalize(p["name"]): p for p in tomllib.loads(lock.read_text())["package"]}
    wheelhouse = out / "wheelhouse"
    wheelhouse.mkdir(parents=True, exist_ok=True)
    problems, kept, files = [], [], 0
    for req in parse_export(export):
        arches_needing = [a for a in arches if needed_on(req, minor, a)]
        if not arches_needing:
            continue  # e.g. a macOS-only dependency: not part of a Linux release
        pkg = packages.get(req["name"])
        if not pkg or pkg["version"] != req["version"]:
            problems.append(f"{req['name']}=={req['version']}: not in uv.lock (stale export?)")
            continue
        wheels = [
            w
            for w in pkg.get("wheels", [])
            if any(
                compatible(urllib.parse.unquote(w["url"].rsplit("/", 1)[1]), minor, a, max_glibc)
                for a in arches_needing
            )
        ]
        for a in arches_needing:
            if not any(
                compatible(urllib.parse.unquote(w["url"].rsplit("/", 1)[1]), minor, a, max_glibc)
                for w in wheels
            ):
                problems.append(
                    f"{req['name']}=={req['version']}: no wheel for CPython 3.{minor} on linux/{a}"
                )
        for w in wheels:
            name = urllib.parse.unquote(w["url"].rsplit("/", 1)[1])
            algo, expected = w["hash"].split(":", 1)
            dest = wheelhouse / name
            if dest.exists() and hashlib.new(algo, dest.read_bytes()).hexdigest() == expected:
                files += 1
                continue
            data = download(w["url"], index_name)
            if hashlib.new(algo, data).hexdigest() != expected:
                raise SystemExit(
                    f"HASH MISMATCH {name}: the mirror served different bytes than uv.lock records"
                )
            part = dest.with_name(dest.name + ".part")
            part.write_bytes(data)
            part.replace(dest)
            files += 1
        kept.append(req)
    if problems:
        raise SystemExit(
            "Cannot build an offline release from binary wheels:\n  "
            + "\n  ".join(problems)
            + "\nPick a version that ships wheels for these targets, or build the wheel yourself"
            + " and publish it to your mirror."
        )
    lines = ["--no-index", "--find-links wheelhouse"] + [ln for r in kept for ln in r["lines"]]
    (out / "requirements.txt").write_text("\n".join(lines) + "\n")
    return {"packages": len(kept), "wheels": files}


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--lock", required=True, type=pathlib.Path)
    ap.add_argument(
        "--export", required=True, type=pathlib.Path, help="output of `uv export --locked`"
    )
    ap.add_argument("--out", required=True, type=pathlib.Path, help="release directory to create")
    ap.add_argument("--python", default="3.12")
    ap.add_argument("--arch", action="append", default=[])
    ap.add_argument(
        "--max-glibc", default="2_39", help="newest glibc among target runtimes, as 2_XX"
    )
    ap.add_argument("--index-name", default="nexus")
    a = ap.parse_args()
    minor = int(a.python.split(".")[1])
    res = build(
        a.lock,
        a.export.read_text(),
        a.out,
        minor,
        a.arch or ["x86_64", "aarch64"],
        int(a.max_glibc.split("_")[1]),
        a.index_name,
    )
    print(f"{res['wheels']} wheels for {res['packages']} packages", file=sys.stderr)


if __name__ == "__main__":
    main()
