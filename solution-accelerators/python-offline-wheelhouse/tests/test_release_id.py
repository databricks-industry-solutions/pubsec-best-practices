"""release_id is a content address: same inputs, same path; any change, new path."""

import shutil

import release_id

from tests.conftest import EXAMPLE


def copy_project(tmp_path):
    dst = tmp_path / "proj"
    dst.mkdir()
    for f in ("uv.lock", "targets.json"):
        shutil.copy(EXAMPLE / f, dst / f)
    return dst


def test_deterministic(tmp_path):
    proj = copy_project(tmp_path)
    assert release_id.release_id(proj, "py312") == release_id.release_id(EXAMPLE, "py312")
    assert len(release_id.release_id(proj, "py312")) == 16


def test_changes_with_lock(tmp_path):
    proj = copy_project(tmp_path)
    before = release_id.release_id(proj, "py312")
    (proj / "uv.lock").write_text((proj / "uv.lock").read_text() + "\n# changed\n")
    assert release_id.release_id(proj, "py312") != before


def test_changes_with_target_spec(tmp_path):
    proj = copy_project(tmp_path)
    before = release_id.release_id(proj, "py312")
    t = proj / "targets.json"
    t.write_text(t.read_text().replace('"2_39"', '"2_28"'))
    assert release_id.release_id(proj, "py312") != before
