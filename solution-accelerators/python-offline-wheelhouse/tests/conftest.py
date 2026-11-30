"""Build real, signed release directories in tmp_path, exactly the way
scripts/hydrate.sh lays them out, so tests can attack them. No Docker/Nexus."""

import json
import pathlib
import subprocess
import sys

import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

ROOT = pathlib.Path(__file__).resolve().parents[1]
SCRIPTS = ROOT / "scripts"
EXAMPLE = ROOT / "example-project"

WHEELS = [
    "attrs-26.1.0-py3-none-any.whl",
    "rpds_py-2026.9.1-cp312-cp312-manylinux_2_17_x86_64.manylinux2014_x86_64.whl",
    "rpds_py-2026.9.1-cp312-cp312-manylinux_2_17_aarch64.manylinux2014_aarch64.whl",
    "simplejson-3.19.3-cp312-cp312-manylinux_2_17_x86_64.manylinux2014_x86_64.whl",
]


def run(*args, **kw):
    return subprocess.run([sys.executable, *map(str, args)], capture_output=True, text=True, **kw)


def sign(release: pathlib.Path, key: Ed25519PrivateKey) -> None:
    (release / "manifest.sig").write_bytes(key.sign((release / "manifest.json").read_bytes()))


@pytest.fixture
def keypair(tmp_path):
    key = Ed25519PrivateKey.generate()
    pub = tmp_path / "pub.pem"
    pub.write_bytes(
        key.public_key().public_bytes(
            serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo
        )
    )
    return key, pub


@pytest.fixture
def release(tmp_path, keypair):
    """A complete signed release: wheelhouse, requirements.txt, sbom, manifest, sig."""
    key, _ = keypair
    rel = tmp_path / "rel" / "0123456789abcdef" / "py312"
    (rel / "wheelhouse").mkdir(parents=True)
    for i, name in enumerate(WHEELS):
        (rel / "wheelhouse" / name).write_bytes(f"wheel-{i}-{name}".encode())
    reqs = run(SCRIPTS / "make_runtime_reqs.py", rel, "0123456789abcdef", "py312", check=True)
    (rel / "requirements.txt").write_text(reqs.stdout)
    (rel / "sbom.cdx.json").write_text("{}")
    run(
        SCRIPTS / "write_manifest.py",
        rel,
        "0123456789abcdef",
        EXAMPLE / "targets.json",
        "py312",
        EXAMPLE / "pyproject.toml",
        EXAMPLE / "uv.lock",
        check=True,
    )
    sign(rel, key)
    return rel


def rewrite_manifest(release: pathlib.Path, mutate) -> None:
    m = json.loads((release / "manifest.json").read_text())
    mutate(m)
    (release / "manifest.json").write_text(json.dumps(m, indent=2, sort_keys=True) + "\n")
