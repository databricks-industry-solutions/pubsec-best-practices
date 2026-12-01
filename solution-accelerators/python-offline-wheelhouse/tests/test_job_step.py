"""The job-step path: committed release id, stale-id check, and publishing by file copy."""

import offline_wheelhouse as kit
import pytest

from tests.conftest import EXAMPLE

ARGS = ("3.12", ["x86_64", "aarch64"], "2.39")


def test_write_then_check_release_file(tmp_path, capsys):
    f = tmp_path / "release.yml"
    kit.main(["id", "--project", str(EXAMPLE), "--write", str(f)])
    rid = kit.release_id(EXAMPLE, *ARGS)
    assert kit.committed_id(f) == rid and "release_id:" in f.read_text()
    kit.main(["id", "--project", str(EXAMPLE), "--check", str(f)])  # passes
    f.write_text(f.read_text().replace(rid, "0" * 16))
    with pytest.raises(SystemExit, match="is stale"):
        kit.main(["id", "--project", str(EXAMPLE), "--check", str(f)])


def test_ensure_fails_fast_on_a_stale_committed_id(tmp_path):
    # Before touching uv, Nexus or the Volume.
    with pytest.raises(SystemExit, match="stale release id"):
        kit.ensure(EXAMPLE, str(tmp_path), "0" * 16, *ARGS, "nexus", None, None)


def test_publish_copies_locally_when_the_volume_is_mounted(release, tmp_path):
    volume = tmp_path / "volume"
    volume.mkdir()
    dest = kit.publish(release, str(volume))  # a real directory, so no CLI is used
    assert dest == str(volume / "releases" / "0123456789abcdef" / "py312")
    assert kit.verify(dest)["ok"] is True


def test_two_identical_publishes_are_safe(release, tmp_path):
    volume = tmp_path / "volume"
    volume.mkdir()
    first = kit.publish(release, str(volume))
    (
        volume / "releases" / "0123456789abcdef" / "py312" / "requirements.txt"
    ).unlink()  # mid-publish
    assert kit.publish(release, str(volume)) == first
    assert kit.verify(first)["ok"] is True


def test_published_release_is_never_overwritten(release, tmp_path):
    volume = tmp_path / "volume"
    volume.mkdir()
    dest = kit.publish(release, str(volume)) + "/requirements.txt"
    before = open(dest).read()
    (release / "requirements.txt").write_text(before + "# changed\n")
    kit.publish(release, str(volume))  # reports "already published"
    assert open(dest).read() == before  # the published copy is untouched
