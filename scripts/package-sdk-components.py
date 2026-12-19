#!/usr/bin/env python3
"""Package the platform-independent Client and TUI SDK archives.

Usage: python3 scripts/package-sdk-components.py --out DIR

The SDK version is read from crates/hya-bundle-sdk/Cargo.toml. Native and
tool archives are produced by the release workflow, not by this script.
Only the Python standard library is used so the release runner's Python 3.10
can run the packaging step without installing dependencies.
"""
import argparse
import gzip
import io
import json
import re
import subprocess
import tarfile
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SDK_CARGO = "crates/hya-bundle-sdk/Cargo.toml"
CLIENT_CRATES = ("hya-api", "hya-proto-build", "hya-protojson")
CLIENT_CRATE_ROOTS = tuple(f"crates/{name}" for name in CLIENT_CRATES)
TUI_ROOT = "packages/hya-tui-sdk"
VERSION_RE = re.compile(r"(?:0|[1-9][0-9]*)(?:\.(?:0|[1-9][0-9]*)){2}")
TABLE_RE = re.compile(r"^\s*\[([^\[\]]+)\]\s*(?:#.*)?$")
ENTRY_RE = re.compile(r"^([A-Za-z0-9_-]+)\s*(?:\.\s*[A-Za-z0-9_-]+\s*)?=")


def sdk_version(root: Path = ROOT) -> str:
    text = (root / SDK_CARGO).read_text(encoding="utf-8")
    package = _section(text, "package")
    match = re.search(r'(?m)^version\s*=\s*"([^"]+)"\s*(?:#.*)?$', package)
    if not match:
        raise ValueError(f"{SDK_CARGO}: package.version is missing")
    value = match.group(1)
    if not VERSION_RE.fullmatch(value):
        raise ValueError(f"{SDK_CARGO}: expected canonical X.Y.Z, got {value!r}")
    return value


def _section(text: str, name: str) -> str:
    lines = text.splitlines()
    out = []
    active = False
    for line in lines:
        match = TABLE_RE.match(line)
        if match:
            active = match.group(1).strip() == name
            continue
        if active:
            out.append(line)
    return "\n".join(out)


def _sections(text: str) -> dict:
    result = {}
    current = None
    for line in text.splitlines():
        match = TABLE_RE.match(line)
        if match:
            current = match.group(1).strip()
            result.setdefault(current, [])
        elif current is not None:
            result[current].append(line)
    return result


def _entries(lines):
    """Return ordered (key, raw_lines) pairs from a simple Cargo.toml section."""
    entries = []
    key = None
    raw = []

    def flush():
        if key is not None:
            entries.append((key, raw))

    for line in lines:
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        match = ENTRY_RE.match(line)
        if match:
            flush()
            key = match.group(1)
            raw = [line.rstrip()]
        elif key is not None:
            raw.append(line.rstrip())
    flush()
    return entries


def _workspace_keys(root: Path) -> list:
    keys = []
    for crate in CLIENT_CRATES:
        manifest = (root / f"crates/{crate}/Cargo.toml").read_text(encoding="utf-8")
        for table, lines in _sections(manifest).items():
            if table not in ("dependencies", "build-dependencies", "dev-dependencies"):
                continue
            for key, raw in _entries(lines):
                body = "\n".join(raw)
                if re.search(r"\bworkspace\s*=\s*true\b", body):
                    if key not in keys:
                        keys.append(key)
    return keys


def _client_workspace(root: Path) -> str:
    source = (root / "Cargo.toml").read_text(encoding="utf-8")
    sections = _sections(source)
    if "workspace.dependencies" not in sections:
        raise ValueError("Cargo.toml: missing [workspace.dependencies]")
    wanted = _workspace_keys(root)
    deps = dict(_entries(sections["workspace.dependencies"]))
    missing = [key for key in wanted if key not in deps]
    if missing:
        raise ValueError(f"Cargo.toml: workspace dependencies missing {missing}")

    package_entries = dict(_entries(sections.get("workspace.package", [])))
    package_entries.pop("version", None)

    resolver = "3"
    for line in sections.get("workspace", []):
        match = re.match(r'^\s*resolver\s*=\s*"([^"]+)"', line)
        if match:
            resolver = match.group(1)
            break

    out = [
        "# Independent Hya Client SDK workspace.",
        "[workspace]",
        f'resolver = "{resolver}"',
        "members = [",
    ]
    out.extend(f'    "{path}",' for path in CLIENT_CRATE_ROOTS)
    out.extend(["]", "", "[workspace.package]"])
    for key, raw in package_entries.items():
        out.append(raw[0])
        out.extend(raw[1:])
    out.extend(["", "[workspace.dependencies]"])
    for key in wanted:
        raw = deps[key]
        out.extend(raw)
    for table in sorted(sections):
        if table.startswith("workspace.lints."):
            lines = [line.rstrip() for line in sections[table]
                     if line.strip() and not line.strip().startswith("#")]
            out.extend(["", f"[{table}]"])
            out.extend(lines)
    return "\n".join(out) + "\n"


def _collect(root: Path, directory: str, dest: str) -> dict:
    files = {}
    base = root / directory
    for path in sorted(base.rglob("*")):
        if not path.is_file() or path.is_symlink():
            continue
        if any(part in ("node_modules", "__pycache__", ".git") for part in path.parts):
            continue
        if path.name == ".DS_Store":
            continue
        rel = path.relative_to(base).as_posix()
        files[f"{dest}/{rel}"] = path.read_bytes()
    return files


def _manifest(version: str, component: str) -> bytes:
    return (json.dumps({"sdk_version": version, "component": component}, indent=2) + "\n").encode()


def client_files(root: Path, version: str) -> dict:
    files = {
        "sdk-manifest.json": _manifest(version, "client"),
        "Cargo.toml": _client_workspace(root).encode(),
        "Cargo.lock": (root / "Cargo.lock").read_bytes(),
        "rust-toolchain.toml": (root / "rust-toolchain.toml").read_bytes(),
    }
    for crate in CLIENT_CRATES:
        files.update(_collect(root, f"crates/{crate}", f"crates/{crate}"))
    files.update(_collect(root, "proto/hya/v2", "proto/hya/v2"))
    # Cargo must resolve features in the smaller workspace, not the host's
    # unified dependency graph. Seed it with the tested versions as for Native.
    with tempfile.TemporaryDirectory() as scratch:
        for name, data in files.items():
            path = Path(scratch, name)
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(data)
        subprocess.run(["cargo", "tree", "--offline", "-p", "hya-api", "--features", "client"],
                       cwd=scratch, check=True, stdout=subprocess.DEVNULL)
        files["Cargo.lock"] = Path(scratch, "Cargo.lock").read_bytes()
    return files


def tui_files(root: Path, version: str) -> dict:
    base = root / TUI_ROOT
    files = {
        "sdk-manifest.json": _manifest(version, "tui"),
        "package.json": (base / "package.json").read_bytes(),
        "bun.lock": (base / "bun.lock").read_bytes(),
        "tsconfig.json": (base / "tsconfig.json").read_bytes(),
    }
    files.update(_collect(base, "src", "src"))
    return files


def deterministic_tar_gz(files: dict) -> bytes:
    raw = io.BytesIO()
    with gzip.GzipFile(filename="", mode="wb", fileobj=raw, mtime=0, compresslevel=9) as gz:
        with tarfile.open(fileobj=gz, mode="w", format=tarfile.GNU_FORMAT) as tar:
            for name in sorted(files):
                data = files[name]
                info = tarfile.TarInfo(name)
                info.size = len(data)
                info.mtime = 0
                info.mode = 0o644
                info.uid = 0
                info.gid = 0
                info.uname = ""
                info.gname = ""
                info.type = tarfile.REGTYPE
                tar.addfile(info, io.BytesIO(data))
    return raw.getvalue()


def package(root: Path, out: Path) -> list:
    version = sdk_version(root)
    out.mkdir(parents=True, exist_ok=True)
    written = []
    for component, builder in (("client", client_files), ("tui", tui_files)):
        name = f"hya-{component}-sdk-{version}.tar.gz"
        data = deterministic_tar_gz(builder(root, version))
        path = out / name
        path.write_bytes(data)
        written.append(path)
    return written


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True, help="output directory")
    args = parser.parse_args()
    for path in package(ROOT, args.out):
        print(path)


if __name__ == "__main__":
    main()
