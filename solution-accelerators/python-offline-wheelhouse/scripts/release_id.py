"""Content address for a release: sha256(uv.lock || target spec || builder version).

Same lock + same target -> same path, so a release directory is written once
and never overwritten. Bump BUILDER_VERSION when the build changes in a way
that changes output bytes.
"""

import hashlib
import json
import pathlib
import sys

BUILDER_VERSION = "3"  # 3: built from uv.lock (fetch_wheels.py)


def release_id(project: pathlib.Path, target_name: str) -> str:
    """project: directory holding uv.lock and targets.json."""
    targets = json.loads((project / "targets.json").read_text())["targets"]
    target = next(t for t in targets if t["name"] == target_name)
    h = hashlib.sha256()
    h.update((project / "uv.lock").read_bytes())
    h.update(json.dumps(target, sort_keys=True).encode())
    h.update(BUILDER_VERSION.encode())
    return h.hexdigest()[:16]


if __name__ == "__main__":
    print(release_id(pathlib.Path(sys.argv[1]), sys.argv[2]))
