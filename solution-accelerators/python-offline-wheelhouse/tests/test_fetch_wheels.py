"""The build: pick the right wheels from uv.lock, check every byte, write an offline requirements.txt."""

import fetch_wheels
import pytest

from tests.conftest import ARM, X86, make_mirror


@pytest.mark.parametrize(
    "filename, arch, ok",
    [
        ("a-1-py3-none-any.whl", "x86_64", True),
        ("a-1-py2.py3-none-any.whl", "aarch64", True),
        (f"a-1-cp312-cp312-{X86}.whl", "x86_64", True),
        (f"a-1-cp312-cp312-{X86}.whl", "aarch64", False),
        (f"a-1-cp312-cp312-{ARM}.whl", "aarch64", True),
        ("a-1-cp38-abi3-manylinux_2_28_x86_64.whl", "x86_64", True),  # stable ABI, older CPython
        ("a-1-cp311-cp311-manylinux_2_17_x86_64.whl", "x86_64", False),
        ("a-1-cp313-cp313-manylinux_2_17_x86_64.whl", "x86_64", False),
        ("a-1-cp312-cp312t-manylinux_2_17_x86_64.whl", "x86_64", False),  # free-threaded build
        ("a-1-cp312-cp312-manylinux_2_40_x86_64.whl", "x86_64", False),  # newer glibc than targets
        ("a-1-cp312-cp312-musllinux_1_2_x86_64.whl", "x86_64", False),
        ("a-1-cp312-cp312-macosx_11_0_arm64.whl", "aarch64", False),
        ("a-1-cp312-cp312-manylinux1_x86_64.whl", "x86_64", True),
    ],
)
def test_compatible(filename, arch, ok):
    assert fetch_wheels.compatible(filename, 12, arch, 39) is ok


def test_requirements_are_offline_and_relocatable(release):
    lines = (release / "requirements.txt").read_text().splitlines()
    assert lines[:2] == ["--no-index", "--find-links wheelhouse"]


def test_only_compatible_wheels_are_downloaded(release):
    names = sorted(p.name for p in (release / "wheelhouse").iterdir())
    assert names == sorted(
        [
            "attrs-26.1.0-py3-none-any.whl",
            f"rpds_py-2026.9.1-cp312-cp312-{X86}.whl",
            f"rpds_py-2026.9.1-cp312-cp312-{ARM}.whl",
            f"x86only-1.0-cp312-cp312-{X86}.whl",
        ]
    )


def test_platform_only_dependencies(release):
    reqs = (release / "requirements.txt").read_text()
    assert "appnope" not in reqs  # macOS-only: dropped from the Linux release
    assert "x86only==1.0 ; platform_machine == 'x86_64'" in reqs  # kept, marker intact


def test_missing_wheel_for_an_arch_fails_with_the_package_named(tmp_path):
    lock, export = make_mirror(
        tmp_path, [("purec", "2.0", None, [f"purec-2.0-cp312-cp312-{X86}.whl"])]
    )
    with pytest.raises(SystemExit, match=r"purec==2.0: no wheel for CPython 3.12 on linux/aarch64"):
        fetch_wheels.build(lock, export, tmp_path / "rel", 12, ["x86_64", "aarch64"], 39)
    assert not (tmp_path / "rel" / "requirements.txt").exists()


def test_sdist_only_package_fails(tmp_path):
    lock, export = make_mirror(tmp_path, [("docopt", "0.6.2", None, [])])
    with pytest.raises(SystemExit, match="docopt==0.6.2: no wheel"):
        fetch_wheels.build(lock, export, tmp_path / "rel", 12, ["x86_64"], 39)


def test_mirror_serving_different_bytes_fails(tmp_path):
    lock, export = make_mirror(
        tmp_path, [("attrs", "26.1.0", None, ["attrs-26.1.0-py3-none-any.whl"])]
    )
    (tmp_path / "mirror" / "attrs-26.1.0-py3-none-any.whl").write_bytes(b"tampered")
    with pytest.raises(SystemExit, match="HASH MISMATCH attrs-26.1.0-py3-none-any.whl"):
        fetch_wheels.build(lock, export, tmp_path / "rel", 12, ["x86_64"], 39)


def test_export_not_matching_lock_fails(tmp_path):
    lock, export = make_mirror(
        tmp_path, [("attrs", "26.1.0", None, ["attrs-26.1.0-py3-none-any.whl"])]
    )
    with pytest.raises(SystemExit, match="not in uv.lock"):
        fetch_wheels.build(
            lock, export.replace("26.1.0", "25.0.0"), tmp_path / "rel", 12, ["x86_64"], 39
        )
