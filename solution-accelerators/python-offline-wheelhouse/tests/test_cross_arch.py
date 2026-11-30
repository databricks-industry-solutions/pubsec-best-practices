"""Only compiled packages are cross-downloaded, for every glibc up to the target's."""

from tests.conftest import SCRIPTS, run

LOCKED = """\
attrs==26.1.0 \\
    --hash=sha256:aaa
rpds-py==2026.9.1 ; sys_platform == 'linux' \\
    --hash=sha256:bbb \\
    --hash=sha256:ccc
simplejson==3.19.3 \\
    --hash=sha256:ddd
"""


def test_platform_flags_cover_manylinux_range():
    out = run(
        SCRIPTS / "cross_arch.py", "--platforms", "aarch64", "2_28", check=True
    ).stdout.split()
    tags = out[1::2]
    assert tags[0] == "manylinux_2_17_aarch64" and tags[-2] == "manylinux_2_28_aarch64"
    assert tags[-1] == "manylinux2014_aarch64" and len(tags) == 13


def test_only_platform_specific_packages_are_selected(tmp_path):
    wh = tmp_path / "wheelhouse"
    wh.mkdir()
    (wh / "attrs-26.1.0-py3-none-any.whl").write_bytes(b"")
    (wh / "rpds_py-2026.9.1-cp312-cp312-manylinux_2_17_x86_64.whl").write_bytes(b"")
    (wh / "simplejson-3.19.3-cp312-cp312-manylinux_2_17_x86_64.whl").write_bytes(b"")
    locked = tmp_path / "locked.txt"
    locked.write_text(LOCKED)
    out = run(SCRIPTS / "cross_arch.py", wh, locked, "aarch64", "2_39", check=True).stdout
    assert out.startswith("rpds-py==2026.9.1") and "simplejson==3.19.3" in out
    assert "attrs" not in out
    assert "--hash=sha256:bbb" in out and "--hash=sha256:ccc" in out  # hashes carried over
