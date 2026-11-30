"""Policy checks on the pinned project: one private index, nothing from public PyPI."""

import json
import tomllib

import fetch_wheels

from tests.conftest import EXAMPLE


def test_single_default_index_and_no_extra_indexes():
    uv = tomllib.loads((EXAMPLE / "pyproject.toml").read_text())["tool"]["uv"]
    indexes = uv["index"]
    assert len(indexes) == 1 and indexes[0]["default"] is True  # replaces PyPI, not added to it
    assert "extra-index-url" not in uv and "index-url" not in uv


def test_lock_never_references_public_pypi():
    lock = (EXAMPLE / "uv.lock").read_text()
    url = tomllib.loads((EXAMPLE / "pyproject.toml").read_text())["tool"]["uv"]["index"][0]["url"]
    assert "pypi.org" not in lock and "pythonhosted.org" not in lock
    sources = {
        p["source"].get("registry")
        for p in tomllib.loads(lock)["package"]
        if "registry" in p["source"]
    }
    assert sources == {url}


def test_every_target_builds_both_arches():
    # Serverless can schedule onto aarch64; an x86_64-only wheelhouse fails there.
    for t in json.loads((EXAMPLE / "targets.json").read_text())["targets"]:
        assert {"x86_64", "aarch64"} <= set(t["arches"]), t["name"]


def test_every_locked_package_has_wheels_for_every_target():
    # The build refuses packages without wheels; catch that here, offline, first.
    lock = tomllib.loads((EXAMPLE / "uv.lock").read_text())
    for t in json.loads((EXAMPLE / "targets.json").read_text())["targets"]:
        minor, glibc = int(t["python"].split(".")[1]), int(t["max_glibc"].split("_")[1])
        for p in lock["package"]:
            if "registry" not in p["source"]:
                continue
            files = [w["url"].rsplit("/", 1)[1] for w in p.get("wheels", [])]
            for arch in t["arches"]:
                assert any(fetch_wheels.compatible(f, minor, arch, glibc) for f in files), (
                    p["name"],
                    arch,
                )
