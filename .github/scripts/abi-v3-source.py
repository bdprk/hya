#!/usr/bin/env python3
"""Exercise registry source installation and RPC with a local, pinned test bundle."""
import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

FIXTURE = Path(__file__).resolve().parents[2] / "crates/hya-backend/tests/fixtures/cli-driver-example"


def write_json(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data) + "\n")


def registry(root, entry):
    source = root / "source"
    shutil.copytree(FIXTURE / "native/src", source / "native/src")
    suffix = "dylib" if sys.platform == "darwin" else "so"
    manifest = (FIXTURE / "bundle.yaml").read_text()
    if entry == "hya-bundle-sdk":
        manifest = manifest.replace("crate_dir: native", f"crate_dir: native\n  library: native/example.{suffix}")
    (source / "bundle.yaml").write_text(manifest)
    # Compile the exact same source against either public crate. The old
    # import name also verifies that re-exported macros remain hygienic.
    (source / "native/Cargo.toml").write_text(f"""
[package]
name = "hya-cli-driver-example"
version = "1.0.0"
edition = "2024"
[lib]
crate-type = ["cdylib"]
[dependencies]
hya-bundle-sdk = {{ package = "{entry}", version = "1" }}
""")

    def git(*args):
        return subprocess.check_output(["git", *args], cwd=source, text=True).strip()

    git("init", "--quiet")
    git("add", "bundle.yaml", "native")
    git("-c", "user.name=fixture", "-c", "user.email=test@example.invalid",
        "-c", "commit.gpgSign=false", "commit", "-qm", "source fixture")
    commit = git("rev-parse", "HEAD")
    reg = root / "registry"
    write_json(reg / ".well-known/hya-registry-v2.json", {
        "protocol_version": 2, "name": "fixture", "index_url": "v2/index.json",
        "bundle_url_template": "v2/bundles/{publisher}/{name}.json",
    })
    write_json(reg / "v2/bundles/hya/cli-driver-example.json", {
        "schema_version": 2, "id": "hya/cli-driver-example", "publisher": "hya",
        "trust_tier": "local", "versions": [{
            "version": "1.0.0", "runtime_kind": "native", "requires": [], "artifacts": [],
            "source": {
                "git_url": source.as_uri(), "commit": commit, "crate_dir": "native",
                "abi_version": 3, "compatible_abi_sdk": "sdk.tar.gz",
                "optional_interfaces": [{"interface_id": 6, "min_revision": 2}],
            },
        }],
    })
    return reg


def check(root, host, sdk, mode, entry):
    reg = registry(root, entry)
    env = {k: v for k, v in os.environ.items() if not k.startswith(("HYA_", "XDG_"))}
    env.setdefault("CARGO_HOME", str(Path.home() / ".cargo"))
    if "RUSTUP_HOME" not in env and shutil.which("rustup"):
        env["RUSTUP_HOME"] = subprocess.check_output(["rustup", "show", "home"], text=True).strip()
    if "RUSTUP_TOOLCHAIN" not in env and shutil.which("rustup"):
        env["RUSTUP_TOOLCHAIN"] = subprocess.check_output(["rustup", "show", "active-toolchain"], text=True).split()[0]
    env.update(HOME=str(root / "home"), HYA_DISABLE_MODELS_FETCH="1", HYA_DISABLE_LOCAL_DISCOVERY="1",
               HYA_NATIVE_BUILD_TARGET_DIR=os.environ.get("HYA_NATIVE_BUILD_TARGET_DIR", str(root / "build")),
               NO_COLOR="1")
    for key in ("CONFIG", "DATA", "STATE", "CACHE"):
        env[f"XDG_{key}_HOME"] = str(root / key.lower())
    if mode == "directory":
        env["HYA_ABI_SDK_DIR"] = str(sdk)
    elif mode == "archive":
        env["HYA_ABI_SDK_ARCHIVE"] = str(sdk)
    else:
        shutil.copyfile(sdk, reg / "sdk.tar.gz")

    def run(*args):
        print("+", host, *args, flush=True)
        return subprocess.check_output([host, *args], text=True, cwd=root, env=env, stdin=subprocess.DEVNULL)

    run("bundle", "registry", "remove", "official")
    run("bundle", "registry", "add", "fixture", reg.as_uri() + "/")
    install = ("bundle", "install", "--from-source", "--registry", "fixture",
               "-y", "hya/cli-driver-example")
    run(*install)
    if mode == "registry":
        # A second installation can only succeed with the cached archive.
        (reg / "sdk.tar.gz").unlink()
        # Keep the cache but install into a fresh profile. Rebuilds may have
        # different library bytes and cannot replace an installed version.
        env["XDG_DATA_HOME"] = str(root / "data-second")
        env["XDG_STATE_HOME"] = str(root / "state-second")
        run(*install)
    for args, expected in [
        (("example-echo", "--text", "hi", "--times", "2", "--loud"), "HI\nHI\n"),
        (("example-status", "--name", "probe"), "probe: ok\n"),
    ]:
        actual = run(*args)
        if actual != expected:
            raise RuntimeError(f"{args}: {actual!r}, expected {expected!r}")
    print(f"PASS {mode} {entry}: driver and BundleApi")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", type=Path, required=True)
    parser.add_argument("--sdk", type=Path, required=True)
    parser.add_argument("--source", choices=("directory", "archive", "registry"), default="registry")
    parser.add_argument("--entry", choices=("hya-bus", "hya-bundle-sdk"), default="hya-bundle-sdk")
    options = parser.parse_args()
    with tempfile.TemporaryDirectory() as scratch:
        check(Path(scratch).resolve(), options.host.resolve(), options.sdk.resolve(), options.source, options.entry)
