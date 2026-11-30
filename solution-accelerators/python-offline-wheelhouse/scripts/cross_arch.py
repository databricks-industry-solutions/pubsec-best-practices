"""Emit pip --platform flags and the filtered, hash-pinned requirements for the
packages that need an arch-specific wheel on a NON-native arch.

Only packages whose native artifact is platform-specific (not *-none-any) are
cross-downloaded; pure wheels (including the ones we built from sdists) work
everywhere. Cross-downloading uses --only-binary=:all:, so a compiled package
with no wheel for an arch FAILS THE BUILD here instead of failing at runtime.

  cross_arch.py <wheelhouse> <locked.txt> <arch> <max_glibc e.g. 2_39>  -> writes filtered reqs to stdout
  cross_arch.py --platforms <arch> <max_glibc>                          -> prints --platform flags
"""

import pathlib
import re
import sys


def platforms(arch: str, max_glibc: str) -> list[str]:
    hi = int(max_glibc.split("_")[1])
    tags = [f"manylinux_2_{m}_{arch}" for m in range(17, hi + 1)]
    return tags + [f"manylinux2014_{arch}"]


if sys.argv[1] == "--platforms":
    print(" ".join(f"--platform {p}" for p in platforms(sys.argv[2], sys.argv[3])))
    sys.exit()

wheelhouse, locked = pathlib.Path(sys.argv[1]), pathlib.Path(sys.argv[2])
native_specific = {
    w.name.split("-")[0].replace("_", "-").lower()
    for w in wheelhouse.glob("*.whl")
    if not w.name.endswith("-none-any.whl")
}
# locked.txt (uv export) = blocks of "name==ver ; markers \ --hash=... \ ..." lines
blocks = re.split(r"\n(?=[A-Za-z0-9])", locked.read_text())
for b in blocks:
    m = re.match(r"([A-Za-z0-9_.\-]+)==", b)
    if m and m.group(1).replace("_", "-").lower() in native_specific:
        print(b.rstrip())
