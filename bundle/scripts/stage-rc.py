"""Prepare a versioned copy of HEAD for the standalone Linux candidate build."""
from pathlib import Path
import re
import subprocess
import sys
import tarfile
import tempfile
import tomllib

ROOT = Path(__file__).resolve().parents[2]


def stage(dest, version):
    if not re.fullmatch(r"(?:0|[1-9][0-9]*)(?:\.(?:0|[1-9][0-9]*)){2}-rc\.[1-9][0-9]*", version):
        raise ValueError("expected X.Y.Z-rc.N")
    dest.mkdir()
    with tempfile.TemporaryFile() as source:
        subprocess.run(["git", "archive", "--format=tar", "HEAD"], cwd=ROOT, stdout=source, check=True)
        source.seek(0)
        with tarfile.open(fileobj=source) as archive:
            archive.extractall(dest, filter="data")

    # Clap uses the Cargo package version. The engine reads versions.toml.
    # Only the backend inherits the workspace version, not the SDK or bundles.
    old = tomllib.loads((dest / "versions.toml").read_text())["version"]
    for name, prefix in [
        ("versions.toml", 'version = "'),
        ("Cargo.toml", '[workspace.package]\nversion = "'),
        ("Cargo.lock", 'name = "hya-backend"\nversion = "'),
        ("packages/hya-tui/frontend-version.ts", 'export const frontendVersion = "'),
    ]:
        path = dest / name
        text = path.read_text()
        original = prefix + old + '"'
        if text.count(original) != 1:
            raise ValueError(f"unexpected version metadata in {name}")
        path.write_text(text.replace(original, prefix + version + '"'))


if __name__ == "__main__":
    directory, candidate = sys.argv[1:]
    stage(Path(directory), candidate)
