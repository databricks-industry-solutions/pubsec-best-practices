"""Write manifest.json for a release dir: provenance + sha256 of every file.

The manifest is the thing that gets signed; verify_release.py checks the
signature, then that the directory contains exactly these files with exactly
these hashes (no missing, no extra).
"""

import datetime
import hashlib
import json
import os
import pathlib
import platform
import subprocess
import sys

out, release_id, targets_file, target_name, pyproject, lock = sys.argv[1:7]
out = pathlib.Path(out)
targets = json.loads(pathlib.Path(targets_file).read_text())["targets"]
target = next(t for t in targets if t["name"] == target_name)


def sha(p: pathlib.Path) -> str:
    return hashlib.sha256(p.read_bytes()).hexdigest()


def tool(cmd):
    try:
        return subprocess.run(cmd, capture_output=True, text=True).stdout.strip()
    except FileNotFoundError:
        return "unavailable"


files = {
    str(p.relative_to(out)): {"sha256": sha(p), "size": p.stat().st_size}
    for p in sorted(out.rglob("*"))
    if p.is_file() and p.name not in ("manifest.json", "manifest.sig")
}
manifest = {
    "schema": 1,
    "release_id": release_id,
    "target": target,
    "created_at": datetime.datetime.now(datetime.UTC).isoformat(timespec="seconds"),
    "provenance": {
        "git_sha": os.environ.get("GIT_SHA", "unknown"),
        "builder_image": os.environ.get("IMAGE_REF", "unknown"),
        "uv": tool(["uv", "--version"]),
        "pip": tool([sys.executable, "-m", "pip", "--version"]).split(" from ")[0],
        "python": platform.python_version(),
        "machine": platform.machine(),
    },
    "inputs": {"pyproject.toml": sha(pathlib.Path(pyproject)), "uv.lock": sha(pathlib.Path(lock))},
    "files": files,
}
(out / "manifest.json").write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")
