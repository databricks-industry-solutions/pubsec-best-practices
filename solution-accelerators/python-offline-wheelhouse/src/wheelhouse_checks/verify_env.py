"""Runtime check, run as a Databricks task AFTER libraries are installed.

Proves, for this compute type:
  1. the release on the Volume is complete and consistent (see verify_release);
  2. every pinned package that applies to this machine is installed at exactly
     the pinned version (catches a preinstalled runtime version silently
     winning, or a partial install);
  3. compiled wheels actually load on this runtime;
  4. reports whether public PyPI is reachable from this compute: an
     informational check on whether egress controls are enforced.

Raises on any failure (1-3). Prints one JSON line prefixed RESULT=.
"""

import argparse
import importlib.metadata as md
import json
import platform
import runpy
import socket
import sys


def egress_open(host: str) -> bool:
    try:
        socket.create_connection((host, 443), timeout=3).close()
        return True
    except OSError:
        return False


def main(argv=None) -> dict:
    ap = argparse.ArgumentParser()
    ap.add_argument("--release-dir", required=True)
    ap.add_argument("--checks-dir", required=True, help="dir holding verify_release.py")
    ap.add_argument(
        "--smoke-test", help="project import_smoke.py to run after verification (optional)"
    )
    ap.add_argument("--label", default="")
    a = ap.parse_args(argv)
    sys.path.insert(0, a.checks_dir)
    import verify_release

    res = {
        "label": a.label,
        "python": platform.python_version(),
        "machine": platform.machine(),
        "failures": [],
    }
    try:
        res["release"] = verify_release.verify(a.release_dir)
    except SystemExit as e:
        res["failures"].append(f"release: {e}")

    try:
        from packaging.markers import Marker
    except ImportError:
        from pip._vendor.packaging.markers import Marker
    with open(f"{a.release_dir}/requirements.txt") as f:
        pinned = verify_release.parse_requirements(f.read())
    expected = {
        name: r["version"]
        for name, r in pinned.items()
        if r["marker"] is None or Marker(r["marker"]).evaluate()
    }
    installed = {}
    for name, want in sorted(expected.items()):
        try:
            dist = md.distribution(name)
            installer = (dist.read_text("INSTALLER") or "?").strip()
            installed[name] = {
                "version": dist.version,
                "installer": installer,
                "path": str(dist.locate_file("")),
            }
            if dist.version != want:
                res["failures"].append(f"{name}: installed {dist.version} != locked {want}")
        except md.PackageNotFoundError:
            res["failures"].append(f"{name}: not installed")
    res["installed"] = installed

    if a.smoke_test:
        try:
            runpy.run_path(a.smoke_test, run_name="__main__")
            res["imports_ok"] = True
        except Exception as e:  # noqa: BLE001
            res["imports_ok"] = False
            res["failures"].append(f"import smoke: {type(e).__name__}: {e}")
    else:
        res["imports_ok"] = None  # not exercised

    res["public_pypi_reachable"] = {
        h: egress_open(h) for h in ("pypi.org", "files.pythonhosted.org")
    }
    res["ok"] = not res["failures"]
    print("RESULT=" + json.dumps(res))
    return res


if __name__ == "__main__":
    # Don't sys.exit(0) on success: serverless Python tasks report ANY SystemExit
    # (even 0) as a failed workload. Raise only on failure.
    r = main()
    if not r["ok"]:
        raise RuntimeError("; ".join(r["failures"]))
