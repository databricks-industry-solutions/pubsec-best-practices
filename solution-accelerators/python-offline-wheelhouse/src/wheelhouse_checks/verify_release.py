"""Verify a release directory before trusting it.

1. manifest.sig is a valid ed25519 signature over manifest.json, made by the
   key whose PUBLIC half ships with the code (git / bundle), not with the
   Volume. Write access to the Volume alone can't forge a release.
2. The directory holds exactly the files in the manifest: none missing, none
   extra (a stray wheel in --find-links is a substitution vector).
3. Every file's sha256 matches.
4. requirements.txt pins exactly the wheels present.

Stdlib only, plus `cryptography` if present (it ships with every DBR /
serverless env); `--openssl` uses the openssl CLI instead.
Exit code 0 = verified. Usable as a library: verify(path, pubkey) -> dict.
"""

import argparse
import hashlib
import json
import pathlib
import subprocess


def _verify_sig(manifest: bytes, sig: bytes, pubkey_pem: bytes, use_openssl: bool) -> None:
    if not use_openssl:
        try:
            from cryptography.hazmat.primitives.serialization import load_pem_public_key
        except ImportError:
            use_openssl = True
    if use_openssl:
        import tempfile

        with tempfile.TemporaryDirectory() as d:
            p = pathlib.Path(d)
            (p / "m").write_bytes(manifest)
            (p / "s").write_bytes(sig)
            (p / "k").write_bytes(pubkey_pem)
            r = subprocess.run(
                [
                    "openssl",
                    "pkeyutl",
                    "-verify",
                    "-pubin",
                    "-inkey",
                    p / "k",
                    "-rawin",
                    "-in",
                    p / "m",
                    "-sigfile",
                    p / "s",
                ],
                capture_output=True,
                text=True,
            )
            if r.returncode != 0:
                raise ValueError(f"bad signature: {r.stdout.strip()} {r.stderr.strip()}")
        return
    try:
        key = load_pem_public_key(pubkey_pem)
    except TypeError:  # cryptography < 3.1 requires an explicit backend
        from cryptography.hazmat.backends import default_backend

        key = load_pem_public_key(pubkey_pem, default_backend())
    key.verify(sig, manifest)  # raises InvalidSignature


def verify(release_dir, pubkey, use_openssl=False) -> dict:
    d = pathlib.Path(release_dir)
    manifest_bytes = (d / "manifest.json").read_bytes()
    try:
        _verify_sig(
            manifest_bytes,
            (d / "manifest.sig").read_bytes(),
            pathlib.Path(pubkey).read_bytes(),
            use_openssl,
        )
    except Exception as e:  # noqa: BLE001
        raise SystemExit(f"FAIL signature: {type(e).__name__}: {e}") from e
    m = json.loads(manifest_bytes)

    actual = {str(p.relative_to(d)) for p in d.rglob("*") if p.is_file()} - {
        "manifest.json",
        "manifest.sig",
    }
    expected = set(m["files"])
    if actual != expected:
        raise SystemExit(
            f"FAIL file set: missing={sorted(expected - actual)} extra={sorted(actual - expected)}"
        )
    for rel, meta in m["files"].items():
        if hashlib.sha256((d / rel).read_bytes()).hexdigest() != meta["sha256"]:
            raise SystemExit(f"FAIL hash: {rel}")

    pinned = {
        line.split("==")[0]
        for line in (d / "requirements.txt").read_text().splitlines()
        if line and not line.startswith(("#", "-"))
    }
    shipped = {
        f.split("/")[-1].split("-")[0].replace("_", "-").lower()
        for f in expected
        if f.endswith(".whl")
    }
    if pinned != shipped:
        raise SystemExit(f"FAIL requirements/wheelhouse mismatch: {pinned ^ shipped}")
    return {
        "verified": True,
        "release_id": m["release_id"],
        "target": m["target"]["name"],
        "git_sha": m["provenance"]["git_sha"],
        "wheels": len(shipped),
    }


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("release_dir")
    ap.add_argument("--pubkey", required=True)
    ap.add_argument("--openssl", action="store_true")
    a = ap.parse_args()
    print(json.dumps(verify(a.release_dir, a.pubkey, a.openssl)))
