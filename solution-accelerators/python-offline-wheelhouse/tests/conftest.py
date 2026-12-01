"""Build real release directories in tmp_path with the real build code
(offline_wheelhouse.fetch_wheels), from a fake uv.lock whose wheel URLs are file:// paths.
No Docker, Nexus or network needed."""

import hashlib
import json
import pathlib

import offline_wheelhouse as kit
import pytest

ROOT = pathlib.Path(__file__).resolve().parents[1]
EXAMPLE = ROOT / "example-project"

X86 = "manylinux_2_17_x86_64.manylinux2014_x86_64"
ARM = "manylinux_2_17_aarch64.manylinux2014_aarch64"

# name, version, export marker, wheel filenames available in the "mirror"
PACKAGES = [
    ("attrs", "26.1.0", "sys_platform == 'linux'", ["attrs-26.1.0-py3-none-any.whl"]),
    (
        "rpds-py",
        "2026.9.1",
        None,
        [
            f"rpds_py-2026.9.1-cp312-cp312-{X86}.whl",
            f"rpds_py-2026.9.1-cp312-cp312-{ARM}.whl",
            "rpds_py-2026.9.1-cp311-cp311-manylinux_2_17_x86_64.whl",  # wrong Python
            "rpds_py-2026.9.1-cp312-cp312-win_amd64.whl",  # wrong OS
            "rpds_py-2026.9.1-cp312-cp312-musllinux_1_2_x86_64.whl",  # wrong libc
        ],
    ),
    # Only needed on x86_64, and only ships an x86_64 wheel: must be accepted.
    ("x86only", "1.0", "platform_machine == 'x86_64'", [f"x86only-1.0-cp312-cp312-{X86}.whl"]),
    # macOS-only dependency (a lock that also targets Macs): not part of a Linux release.
    ("appnope", "0.1.4", "sys_platform == 'darwin'", ["appnope-0.1.4-py2.py3-none-any.whl"]),
]


def make_mirror(tmp_path, packages=PACKAGES):
    """Write wheel files + a uv.lock pointing at them + matching `uv export` text."""
    mirror = tmp_path / "mirror"
    mirror.mkdir()
    lock = ['version = 1\nrequires-python = ">=3.12, <3.13"\n']
    export = []
    for name, version, marker, wheels in packages:
        entries = []
        for w in wheels:
            data = f"{w}-bytes".encode()
            (mirror / w).write_bytes(data)
            h = hashlib.sha256(data).hexdigest()
            entries.append((w, h))
        lock.append(
            f'[[package]]\nname = "{name}"\nversion = "{version}"\n'
            'source = { registry = "https://nexus/repository/pypi-proxy/simple/" }\n'
            "wheels = [\n"
            + "".join(
                f'  {{ url = "file://{mirror / w}", hash = "sha256:{h}", size = 1 }},\n'
                for w, h in entries
            )
            + "]\n"
        )
        head = f"{name}=={version}" + (f" ; {marker}" if marker else "") + " \\"
        hashes = [f"    --hash=sha256:{h}" for _, h in entries] + [
            "    --hash=sha256:" + "0" * 64
        ]  # + an sdist
        export.append("\n".join([head] + [x + " \\" for x in hashes[:-1]] + [hashes[-1]]))
    (tmp_path / "uv.lock").write_text("\n".join(lock))
    return tmp_path / "uv.lock", "\n".join(export) + "\n"


@pytest.fixture
def release(tmp_path):
    lock, export = make_mirror(tmp_path)
    rel = tmp_path / "releases" / "0123456789abcdef" / "py312"
    kit.fetch_wheels(lock, export, rel, minor=12, arches=["x86_64", "aarch64"], max_glibc=39)
    (rel / "sbom.cdx.json").write_text(json.dumps({"bomFormat": "CycloneDX"}))
    return rel
