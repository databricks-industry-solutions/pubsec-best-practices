"""verify_release: a release must be complete and internally consistent."""

import hashlib
import shutil

import offline_wheelhouse as kit
import pytest


def expect_fail(release, reason):
    with pytest.raises(SystemExit) as e:
        kit.verify(release)
    assert reason in str(e.value), e.value


def test_valid_release(release):
    res = kit.verify(release)
    assert res == {
        "ok": True,
        "release_id": "0123456789abcdef",
        "target": "py312",
        "packages": 3,
        "wheels": 4,
    }


def test_flipped_byte_in_wheel(release):
    whl = next((release / "wheelhouse").glob("attrs-*.whl"))
    whl.write_bytes(b"X" + whl.read_bytes()[1:])
    expect_fail(release, f"FAIL hash: wheelhouse/{whl.name}")


def test_stray_wheel(release):
    shutil.copy(
        next((release / "wheelhouse").glob("attrs-*.whl")),
        release / "wheelhouse" / "evil-9.9-py3-none-any.whl",
    )
    expect_fail(release, "unpinned wheel: wheelhouse/evil-9.9-py3-none-any.whl")


def test_missing_wheel(release):
    next((release / "wheelhouse").glob("attrs-*.whl")).unlink()
    expect_fail(release, "missing wheels for: ['attrs']")


def test_unexpected_file(release):
    (release / "install.sh").write_text("curl ... | sh")
    expect_fail(release, "unexpected files: ['install.sh']")


def test_partial_upload_without_requirements(release):
    (release / "requirements.txt").unlink()
    expect_fail(release, "FAIL incomplete")


def test_header_removed(release):
    reqs = release / "requirements.txt"
    reqs.write_text(reqs.read_text().replace("--no-index\n", ""))
    expect_fail(release, "FAIL header")


def test_relocated_release(release, tmp_path):
    moved = tmp_path / "prod" / "releases" / "0123456789abcdef" / "py312"
    shutil.copytree(release, moved)
    assert kit.verify(moved)["ok"] is True


def test_trust_model_consistent_forgery_is_not_detected(release):
    """Documents the design's trust boundary rather than a feature: someone who
    can write the Volume can replace a wheel AND its pinned hash. Consistency
    checks can't catch that; restricting WRITE VOLUME to CI is the control."""
    whl = next((release / "wheelhouse").glob("attrs-*.whl"))
    old = hashlib.sha256(whl.read_bytes()).hexdigest()
    whl.write_bytes(b"malicious but well-formed")
    reqs = release / "requirements.txt"
    reqs.write_text(reqs.read_text().replace(old, hashlib.sha256(whl.read_bytes()).hexdigest()))
    assert kit.verify(release)["ok"] is True


def test_missing_wheel_for_one_architecture(release):
    """rpds-py still has its x86_64 wheel, but aarch64 workers would fail to install."""
    next((release / "wheelhouse").glob("rpds_py-*aarch64*.whl")).unlink()
    expect_fail(release, "missing wheels for: ['rpds-py']")
