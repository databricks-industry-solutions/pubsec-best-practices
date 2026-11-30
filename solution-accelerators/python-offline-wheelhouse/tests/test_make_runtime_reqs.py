"""The runtime requirements.txt is what makes every consumer offline."""

from tests.conftest import SCRIPTS, run


def reqs(release):
    return (release / "requirements.txt").read_text().splitlines()


def test_offline_options_are_inside_the_file(release):
    # Consumers that only accept a requirements path (cluster/job libraries,
    # serverless environments) get --no-index without anyone passing flags.
    lines = reqs(release)
    assert lines[1] == "--no-index"
    assert lines[2] == "--find-links wheelhouse"  # relative: release dir is relocatable


def test_one_line_per_package_with_every_arch_hash(release):
    pkgs = {line.split("==")[0]: line for line in reqs(release) if "==" in line}
    assert set(pkgs) == {"attrs", "rpds-py", "simplejson"}
    assert pkgs["rpds-py"].count("--hash=sha256:") == 2  # x86_64 + aarch64 wheel
    assert pkgs["attrs"].count("--hash=sha256:") == 1


def test_two_versions_of_one_package_is_an_error(release):
    wh = release / "wheelhouse"
    (wh / "attrs-25.0.0-py3-none-any.whl").write_bytes(b"older")
    r = run(SCRIPTS / "make_runtime_reqs.py", release, "x", "py312")
    assert r.returncode != 0 and "two versions" in r.stderr


def test_empty_wheelhouse_is_an_error(tmp_path):
    (tmp_path / "wheelhouse").mkdir()
    r = run(SCRIPTS / "make_runtime_reqs.py", tmp_path, "x", "py312")
    assert r.returncode != 0 and "no wheels" in r.stderr
