"""Check that a release directory is complete and internally consistent.

  1. requirements.txt starts with --no-index and --find-links wheelhouse.
  2. Every wheel in wheelhouse/ is pinned: its name and version match a
     requirement, and its sha256 is one of that requirement's hashes.
  3. Every requirement has at least one wheel.
  4. Nothing else is in the directory (a stray wheel in --find-links is a
     substitution risk even when unpinned).

This catches corruption, partial uploads, a mixed-up promotion and stray files.
It is NOT authentication: someone who can write the Volume can replace a wheel
and its hash together. Restrict WRITE VOLUME to the CI service principal.

Stdlib only. Exit code 0 = consistent. Usable as a library: verify(path) -> dict.
"""

import argparse
import hashlib
import json
import pathlib
import re

ALLOWED = {"requirements.txt", "sbom.cdx.json"}
HEADER = ["--no-index", "--find-links wheelhouse"]


def _norm(name: str) -> str:
    return re.sub(r"[-_.]+", "-", name).lower()


def parse_requirements(text: str) -> dict:
    """{name: {"version": v, "hashes": {...}, "marker": str|None}} from uv-export style text."""
    reqs, cur = {}, None
    for raw in text.splitlines():
        line = raw.strip().rstrip("\\").strip()
        if not line or line.startswith("#") or line in HEADER:
            continue
        if m := re.match(r"^([A-Za-z0-9][A-Za-z0-9._-]*)==([^\s;]+)\s*(?:;\s*(.+))?$", line):
            cur = reqs.setdefault(
                _norm(m.group(1)), {"version": m.group(2), "hashes": set(), "marker": m.group(3)}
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
        if f not in ALLOWED
        and not (f.startswith("wheelhouse/") and f.endswith(".whl") and f.count("/") == 1)
    )
    if extra:
        raise SystemExit(f"FAIL unexpected files: {extra}")

    reqs = parse_requirements(text)
    covered = set()
    for whl in sorted((d / "wheelhouse").glob("*.whl")):
        name, version = whl.name.split("-")[:2]
        req = reqs.get(_norm(name))
        if req is None or req["version"] != version:
            raise SystemExit(f"FAIL unpinned wheel: wheelhouse/{whl.name}")
        if hashlib.sha256(whl.read_bytes()).hexdigest() not in req["hashes"]:
            raise SystemExit(f"FAIL hash: wheelhouse/{whl.name} is not one of the pinned hashes")
        covered.add(_norm(name))
    missing = sorted(set(reqs) - covered)
    if missing:
        raise SystemExit(f"FAIL missing wheels for: {missing}")
    return {
        "ok": True,
        "release_id": d.parent.name,
        "target": d.name,
        "packages": len(reqs),
        "wheels": len(list((d / "wheelhouse").glob("*.whl"))),
    }


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("release_dir")
    print(json.dumps(verify(ap.parse_args().release_dir)))
