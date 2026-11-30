"""verify_release must accept exactly the signed bytes and nothing else."""

import hashlib
import shutil
import subprocess

import pytest
import verify_release
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from tests.conftest import rewrite_manifest, sign


def expect_fail(release, pub, reason):
    with pytest.raises(SystemExit) as e:
        verify_release.verify(release, pub)
    assert reason in str(e.value), e.value


def test_valid_release_verifies(release, keypair):
    _, pub = keypair
    res = verify_release.verify(release, pub)
    assert res == {
        "verified": True,
        "release_id": "0123456789abcdef",
        "target": "py312",
        "git_sha": "unknown",
        "wheels": 3,
    }


def test_flipped_byte_in_wheel_is_rejected(release, keypair):
    whl = next((release / "wheelhouse").glob("attrs-*.whl"))
    data = bytearray(whl.read_bytes())
    data[0] ^= 0xFF
    whl.write_bytes(bytes(data))
    expect_fail(release, keypair[1], f"FAIL hash: wheelhouse/{whl.name}")


def test_planted_extra_wheel_is_rejected(release, keypair):
    # A stray wheel in --find-links is a substitution vector even if unpinned.
    shutil.copy(
        next((release / "wheelhouse").glob("attrs-*.whl")),
        release / "wheelhouse" / "evil-9.9-py3-none-any.whl",
    )
    expect_fail(release, keypair[1], "extra=['wheelhouse/evil-9.9-py3-none-any.whl']")


def test_missing_file_is_rejected(release, keypair):
    (release / "sbom.cdx.json").unlink()
    expect_fail(release, keypair[1], "missing=['sbom.cdx.json']")


def test_forged_manifest_fails_signature(release, keypair):
    # Attacker with Volume write access swaps a wheel AND updates its hash.
    whl = next((release / "wheelhouse").glob("attrs-*.whl"))
    whl.write_bytes(b"malicious")
    rewrite_manifest(
        release,
        lambda m: m["files"][f"wheelhouse/{whl.name}"].update(
            sha256=hashlib.sha256(b"malicious").hexdigest()
        ),
    )
    expect_fail(release, keypair[1], "FAIL signature")


def test_signature_from_another_key_is_rejected(release, keypair):
    sign(release, Ed25519PrivateKey.generate())
    expect_fail(release, keypair[1], "FAIL signature")


def test_requirements_must_match_wheelhouse(release, keypair):
    # Even a correctly signed release is rejected if requirements.txt and the
    # wheelhouse disagree (e.g. a builder bug dropped a package line).
    key, pub = keypair
    reqs = release / "requirements.txt"
    reqs.write_text(
        "".join(
            line
            for line in reqs.read_text().splitlines(keepends=True)
            if not line.startswith("attrs==")
        )
    )
    rewrite_manifest(
        release,
        lambda m: m["files"]["requirements.txt"].update(
            sha256=hashlib.sha256(reqs.read_bytes()).hexdigest()
        ),
    )
    sign(release, key)
    expect_fail(release, pub, "requirements/wheelhouse mismatch")


def test_relocated_release_still_verifies(release, keypair, tmp_path):
    # Promotion is a byte copy to another Volume; nothing path-dependent is signed.
    moved = tmp_path / "prod" / "releases" / "0123456789abcdef" / "py312"
    shutil.copytree(release, moved)
    assert verify_release.verify(moved, keypair[1])["verified"] is True


def _openssl_has_rawin():
    try:
        r = subprocess.run(["openssl", "pkeyutl", "-help"], capture_output=True, text=True)
    except FileNotFoundError:
        return False
    return "-rawin" in (r.stdout + r.stderr)


@pytest.mark.skipif(not _openssl_has_rawin(), reason="needs OpenSSL >= 3 (pkeyutl -rawin)")
def test_openssl_backend_agrees(release, keypair):
    assert verify_release.verify(release, keypair[1], use_openssl=True)["verified"] is True
    sign(release, Ed25519PrivateKey.generate())
    with pytest.raises(SystemExit, match="FAIL signature"):
        verify_release.verify(release, keypair[1], use_openssl=True)
