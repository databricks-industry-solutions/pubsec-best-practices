"""release_id is a content address: same inputs, same id; any change, a new id."""

import shutil

import offline_wheelhouse as kit

from tests.conftest import EXAMPLE

ARGS = ("3.12", ["x86_64", "aarch64"], "2.39")


def project(tmp_path):
    dst = tmp_path / "proj"
    dst.mkdir()
    shutil.copy(EXAMPLE / "uv.lock", dst / "uv.lock")
    return dst


def test_deterministic_and_relocatable(tmp_path):
    rid = kit.release_id(project(tmp_path), *ARGS)
    assert rid == kit.release_id(EXAMPLE, *ARGS) and len(rid) == 16


def test_arch_order_does_not_matter(tmp_path):
    assert kit.release_id(EXAMPLE, "3.12", ["aarch64", "x86_64"], "2.39") == kit.release_id(
        EXAMPLE, *ARGS
    )


def test_changes_with_lock(tmp_path):
    proj = project(tmp_path)
    before = kit.release_id(proj, *ARGS)
    (proj / "uv.lock").write_text((proj / "uv.lock").read_text() + "\n# changed\n")
    assert kit.release_id(proj, *ARGS) != before


def test_changes_with_targets():
    base = kit.release_id(EXAMPLE, *ARGS)
    assert kit.release_id(EXAMPLE, "3.11", ["x86_64", "aarch64"], "2.39") != base
    assert kit.release_id(EXAMPLE, "3.12", ["x86_64"], "2.39") != base
    assert kit.release_id(EXAMPLE, "3.12", ["x86_64", "aarch64"], "2.28") != base


def test_cli_id_matches_function(capsys):
    kit.main(["id", "--project", str(EXAMPLE)])
    assert capsys.readouterr().out.strip() == kit.release_id(EXAMPLE, *ARGS)
