"""Package a standalone, local-catalog benchmark candidate without user state."""
import hashlib
import json
from pathlib import Path
import re
import subprocess
import sys
import tarfile
import tempfile

ROOT = Path(__file__).resolve().parents[2]


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def main(binary, dist, target, commit, output, candidate):
    if not re.fullmatch("[0-9a-f]{40}", commit):
        raise ValueError("expected a full source commit")
    if not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+-rc\.[1-9][0-9]*", candidate):
        raise ValueError("expected an RC version")
    host = subprocess.check_output([binary.resolve(), "--version"], text=True).strip()
    if host != f"hya {candidate}":
        raise ValueError(f"host {host!r} does not match candidate {candidate}")
    registry = dist / "registry.json"
    catalog = json.loads(registry.read_bytes())
    profiles = catalog["profiles"]
    default = profiles["default"]["bundles"]
    pins = profiles["benchmark"]["bundles"]
    if pins != default + ["hya-extra/oneshot@0.1.0"] or any(
        pin.startswith("hya-extra/oneshot@") for pin in default
    ):
        raise ValueError("benchmark must extend default by oneshot alone")
    if "release" in catalog:
        raise ValueError("expected a local catalog")
    files = {"bin/hya": binary, "LICENSE": ROOT / "LICENSE", "dist/registry.json": registry}
    # Include exactly the files referenced by the local catalog. Never archive
    # test homes, registry databases, signing fixtures or stray build files.
    targets = set()
    for name, row in catalog["bundles"].items():
        for version in row["versions"]:
            for asset in version["artifacts"]:
                filename = asset["filename"]
                if (Path(filename).name != filename or asset["download_url"] != filename
                        or not filename.endswith(".hyabundle") or row["trust_tier"] != "local"):
                    raise ValueError(f"invalid local artifact for {name}")
                path = dist / filename
                if path.stat().st_size != asset["size_bytes"] or digest(path) != asset["sha256"]:
                    raise ValueError(f"corrupt artifact for {name}")
                files["dist/" + filename] = path
                targets.add(asset["target"])
    if targets != {"any", target} or not re.fullmatch("[a-z0-9_-]+", target):
        raise ValueError(f"unexpected catalog targets {targets}")
    info = dict(channel="benchmark", commit=commit, target=target, profile="benchmark",
                version=candidate, host=host,
                bun=subprocess.check_output(["bun", "--version"], text=True).strip())
    output.mkdir(parents=True, exist_ok=True)
    archive = output / f"hya-{candidate}-{target}.tar.gz"
    with tempfile.TemporaryDirectory() as tmp:
        files["benchmark.json"] = Path(tmp) / "benchmark.json"
        files["benchmark.json"].write_text(json.dumps(info, indent=2) + "\n")
        checks = Path(tmp) / "SHA256SUMS"
        checks.write_text("".join(f"{digest(path)}  {name}\n" for name, path in sorted(files.items())))
        files["SHA256SUMS"] = checks
        with tarfile.open(archive, "x:gz", compresslevel=6) as tar:
            for name, path in sorted(files.items()):
                if path.is_symlink() or not path.is_file():
                    raise ValueError(f"expected a regular file for {name}")
                tar.add(path, arcname=name, recursive=False)
    archive.with_suffix(".gz.sha256").write_text(f"{digest(archive)}  {archive.name}\n")
    print(archive, info)


if __name__ == "__main__":
    host, source, triple, sha, dest, rc = sys.argv[1:]
    main(Path(host), Path(source), triple, sha, Path(dest), rc)
