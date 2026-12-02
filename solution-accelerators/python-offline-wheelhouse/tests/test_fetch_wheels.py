"""The build: pick the right wheels from uv.lock, check every byte, write an offline requirements.txt."""

import offline_wheelhouse as kit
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
    assert kit.compatible(filename, 12, arch, 39) is ok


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
        kit.fetch_wheels(lock, export, tmp_path / "rel", 12, ["x86_64", "aarch64"], 39)
    assert not (tmp_path / "rel" / "requirements.txt").exists()


def test_sdist_only_package_fails(tmp_path):
    lock, export = make_mirror(tmp_path, [("docopt", "0.6.2", None, [])])
    with pytest.raises(SystemExit, match="docopt==0.6.2: no wheel"):
        kit.fetch_wheels(lock, export, tmp_path / "rel", 12, ["x86_64"], 39)


def test_mirror_serving_different_bytes_fails(tmp_path):
    lock, export = make_mirror(
        tmp_path, [("attrs", "26.1.0", None, ["attrs-26.1.0-py3-none-any.whl"])]
    )
    (tmp_path / "mirror" / "attrs-26.1.0-py3-none-any.whl").write_bytes(b"tampered")
    with pytest.raises(SystemExit, match="HASH MISMATCH attrs-26.1.0-py3-none-any.whl"):
        kit.fetch_wheels(lock, export, tmp_path / "rel", 12, ["x86_64"], 39)


def test_export_not_matching_lock_fails(tmp_path):
    lock, export = make_mirror(
        tmp_path, [("attrs", "26.1.0", None, ["attrs-26.1.0-py3-none-any.whl"])]
    )
    with pytest.raises(SystemExit, match="not in uv.lock"):
        kit.fetch_wheels(
            lock, export.replace("26.1.0", "25.0.0"), tmp_path / "rel", 12, ["x86_64"], 39
        )


@pytest.mark.parametrize(
    "line",
    [
        "mylib @ git+https://git.internal/mylib@0123abc",
        "attrs @ https://files.example/attrs-25.3.0-py3-none-any.whl \\",
        "-e ./packages/shared",
        "./packages/shared",
    ],
)
def test_dependency_not_from_an_index_fails_named(tmp_path, line):
    """git, URL, path and workspace deps aren't in the wheelhouse: fail, don't drop them."""
    lock, export = make_mirror(
        tmp_path, [("attrs", "26.1.0", None, ["attrs-26.1.0-py3-none-any.whl"])]
    )
    export += line + "\n    # via example\n"
    with pytest.raises(SystemExit, match="not from a package index") as e:
        kit.fetch_wheels(lock, export, tmp_path / "rel", 12, ["x86_64"], 39)
    assert line.split()[0] in str(e.value) or line.rstrip(" \\") in str(e.value)
    assert not (tmp_path / "rel" / "requirements.txt").exists()


def test_direct_dependency_for_another_os_is_skipped(tmp_path):
    lock, export = make_mirror(
        tmp_path, [("attrs", "26.1.0", None, ["attrs-26.1.0-py3-none-any.whl"])]
    )
    export += "macfix @ git+https://git.internal/macfix@abc ; sys_platform == 'darwin'\n"
    kit.fetch_wheels(lock, export, tmp_path / "rel", 12, ["x86_64"], 39)
    assert "macfix" not in (tmp_path / "rel" / "requirements.txt").read_text()


def test_forked_lock_with_two_versions_of_a_package(tmp_path):
    """uv.lock holds one [[package]] per version when resolution forks by marker."""
    lock, export = make_mirror(
        tmp_path,
        [
            (
                "numpy",
                "2.3.0",
                "platform_machine == 'x86_64'",
                [f"numpy-2.3.0-cp312-cp312-{X86}.whl"],
            ),
            (
                "numpy",
                "2.2.6",
                "platform_machine != 'x86_64'",
                [f"numpy-2.2.6-cp312-cp312-{ARM}.whl"],
            ),
        ],
    )
    rel = tmp_path / "releases" / "0123456789abcdef" / "py312"
    res = kit.fetch_wheels(lock, export, rel, 12, ["x86_64", "aarch64"], 39)
    assert res == {"packages": 2, "wheels": 2}
    reqs = (rel / "requirements.txt").read_text()
    assert "numpy==2.3.0 ; platform_machine == 'x86_64'" in reqs
    assert "numpy==2.2.6 ; platform_machine != 'x86_64'" in reqs
    assert kit.verify(rel)["packages"] == 2


def test_requirements_pin_only_the_downloaded_wheels(release):
    """Not the sdist or other platforms' wheels: verify relies on every pin having a file."""
    text = (release / "requirements.txt").read_text()
    assert "0" * 64 not in text  # the sdist hash from the export
    pinned = set(__import__("re").findall(r"--hash=sha256:([0-9a-f]{64})", text))
    assert pinned == {kit.digest(w) for w in (release / "wheelhouse").iterdir()}


@pytest.mark.parametrize(
    "name, var",
    [
        ("nexus", "UV_INDEX_NEXUS_USERNAME"),
        ("internal-nexus", "UV_INDEX_INTERNAL_NEXUS_USERNAME"),
        ("corp.pypi", "UV_INDEX_CORP_PYPI_USERNAME"),
    ],
)
def test_credential_variable_names_match_uv(name, var):
    assert kit.env_name(name, "USERNAME") == var


def test_index_credentials_go_only_to_the_index_host(monkeypatch, tmp_path):
    monkeypatch.setenv("UV_INDEX_INTERNAL_NEXUS_USERNAME", "ci")
    monkeypatch.setenv("UV_INDEX_INTERNAL_NEXUS_PASSWORD", "secret")
    monkeypatch.setenv("NETRC", str(tmp_path / "no-netrc"))
    index = ("internal-nexus", "https://nexus.internal/repository/pypi/simple/")
    on_index = "https://nexus.internal/repository/pypi/packages/a-1-py3-none-any.whl"
    assert kit.credentials(on_index, index) == ("ci", "secret")
    assert kit.credentials("https://download.pytorch.org/whl/a.whl", index) is None
    assert kit.credentials("http://nexus.internal/repository/a.whl", index) is None  # downgrade


def test_netrc_credentials_are_used_for_their_host(monkeypatch, tmp_path):
    rc = tmp_path / "netrc"
    rc.write_text("machine nexus.internal login ci password secret\n")
    rc.chmod(0o600)
    monkeypatch.setenv("NETRC", str(rc))
    assert kit.credentials("https://nexus.internal/a.whl", None) == ("ci", "secret")
    assert kit.credentials("https://other.host/a.whl", None) is None


def test_redirects_keep_credentials_only_on_the_same_host():
    import urllib.request

    handler = kit.SameOriginRedirects()
    req = urllib.request.Request("https://nexus.internal/repository/a.whl")
    req.add_unredirected_header("Authorization", "Basic xyz")
    same = handler.redirect_request(req, None, 302, "", {}, "https://nexus.internal/blobs/a.whl")
    s3 = handler.redirect_request(req, None, 302, "", {}, "https://bucket.s3.amazonaws.com/a")
    assert same.unredirected_hdrs.get("Authorization") == "Basic xyz"
    assert "Authorization" not in s3.unredirected_hdrs and not s3.has_header("Authorization")
