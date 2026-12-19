"""Build an artifact inventory alongside the portable or native packages."""
import ctypes
from hashlib import sha256
import json
import os
from pathlib import Path
import subprocess
import sys

import yaml


def run(*args):
    subprocess.run(args, check=True)


def maybe_build_js_bundle(bundle_dir: Path):
    package_json = bundle_dir / "package.json"
    lockfile = bundle_dir / "bun.lock"
    if not package_json.is_file() or not lockfile.is_file():
        return
    scripts = json.loads(package_json.read_text()).get("scripts", {})
    if "build" not in scripts:
        return
    run(
        "bun",
        "install",
        "--cwd",
        str(bundle_dir),
        "--frozen-lockfile",
        "--ignore-scripts",
        "--omit=optional",
    )
    run("bun", "run", "--cwd", str(bundle_dir), "build")


def main():
    xtask, mode, dist, *sdk_args = sys.argv[1:]
    dist = Path(dist)
    dist.mkdir(exist_ok=True)
    native = mode == "native"
    target = json.loads(Path(sdk_args[0]).read_text())["target"] if native else "any"
    libraries = {}
    if native:
        command = ["cargo", "build", "--release", "--lib", "--workspace", "--exclude", "hya-hashline",
                   "--message-format=json-render-diagnostics"]
        with subprocess.Popen(command, stdout=subprocess.PIPE, text=True) as process:
            for line in process.stdout:
                message = json.loads(line)
                if message["reason"] != "compiler-artifact":
                    continue
                for filename in message["filenames"]:
                    if Path(filename).suffix in (".so", ".dylib"):
                        libraries[Path(message["manifest_path"]).resolve()] = Path(filename)
            if process.wait():
                raise SystemExit(process.returncode)

    records = []
    for manifest in sorted(Path(".").glob("*/*/bundle.yaml")):
        bundle = yaml.safe_load(manifest.read_text())
        runtime = bundle.get("runtime", {})
        kind = runtime.get("kind", "static")
        if (kind == "native") != native:
            continue
        identity = bundle["identity"]
        bundle_id = identity["id"]
        if bundle_id == "hya/hashline":
            continue
        filename = f"{bundle_id.replace('/', '--')}-{target}.hyabundle"
        artifact = dist / filename
        if native:
            library = libraries[(manifest.parent / runtime["crate_dir"] / "Cargo.toml").resolve()]
            if runtime["abi_version"] != 3:
                raise ValueError(f"{bundle_id}: official native bundles must use ABI v3")
            ctypes.CDLL(str(library)).hya_v3_entry
            run(xtask, "package-native-tool-library", manifest.parent, library, artifact)
        else:
            if kind == "js":
                maybe_build_js_bundle(manifest.parent)
            if hya := os.environ.get("HYA_BIN"):
                run(hya, "bundle", "pack", manifest.parent, artifact)
            else:
                run(xtask, "package-bundle", manifest.parent, artifact)
        if native and (hya := os.environ.get("HYA_BIN")):
            run(hya, "bundle", "verify", artifact)
        elif (
            not native
            and kind == "js"
            and runtime.get("mode") == "process"
            and "providers" in (runtime.get("capabilities") or [])
            and (hya := os.environ.get("HYA_BIN"))
        ):
            run(hya, "bundle", "verify", "--strict", "--protocol-smoke", artifact)
        if not native and "abi_version" in runtime:
            raise ValueError(f"{bundle_id}: portable bundles cannot declare a native ABI")
        record = dict(
            id=bundle_id, version=identity["version"],
            summary=bundle.get("description", identity.get("description", "")),
            capabilities=runtime.get("capabilities", []), runtime_kind=kind,
            has_tui="tui" in bundle, requires=bundle.get("requires", []),
            subdir=str(manifest.parent), crate_dir=runtime.get("crate_dir"), filename=filename,
        )
        if native:
            record["abi_version"] = 3
            record.update({key: runtime[key] for key in
                           ("encoding", "required_interfaces", "optional_interfaces")
                           if key in runtime})
        records.append(record)
    if any(dist.glob("hya--hashline-*.hyabundle")):
        raise ValueError("stale hya/hashline archive in release directory")
    expected = 18 if native else 14
    if len(records) != expected:
        raise ValueError(f"expected {expected} {mode} bundles, got {len(records)}")
    (dist / f"inventory-{target}.json").write_text(json.dumps(records, indent=2) + "\n")
    paths = sorted(dist.glob("*.hyabundle")) + sorted(dist.glob("inventory-*.json"))
    with (dist / "SHA256SUMS").open("w") as checksums:
        for path in paths:
            digest = sha256()
            with path.open("rb") as stream:
                for chunk in iter(lambda: stream.read(1024 * 1024), b""):
                    digest.update(chunk)
            checksums.write(f"{digest.hexdigest()}  {path.name}\n")


if __name__ == "__main__":
    main()
