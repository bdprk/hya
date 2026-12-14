#!/usr/bin/env python3
"""Install the historical signed HT-19.1 offline fixture."""
import argparse
import functools
import hashlib
import http.server
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
import subprocess
import tempfile
import threading
from urllib.parse import urlsplit


ROOT = Path(__file__).resolve().parents[1]
ARTIFACT_ROUTE = "/v2/artifacts/"
SIGNER = """
#[allow(dead_code)]
mod sigstore_fixture;
use std::{env, fs, io, path::PathBuf};
use sigstore_fixture::FixtureSigner;

fn main() -> io::Result<()> {
    let paths: Vec<PathBuf> = env::args_os().skip(1).map(PathBuf::from).collect();
    let signer = FixtureSigner::new();
    fs::write(&paths[0], signer.root())?;
    for pair in paths[2..].chunks_exact(2) {
        let bytes = fs::read(&pair[0])?;
        let proof = if pair[0] == paths[1] {
            signer.sign_advisories(&bytes)
        } else {
            signer.sign_bundle(&bytes)
        };
        fs::write(&pair[1], proof)?;
    }
    Ok(())
}
"""


def read_json(path):
    return json.loads(path.read_text())


def run(*args, **kwargs):
    return subprocess.check_output(args, text=True, **kwargs)


class Registry(http.server.SimpleHTTPRequestHandler):
    def __init__(self, *args, registry, artifacts, requests, **kwargs):
        self.artifacts = artifacts
        self.requests = requests
        super().__init__(*args, directory=registry, **kwargs)

    def translate_path(self, path):
        route = urlsplit(path).path
        if route.startswith(ARTIFACT_ROUTE):
            filename = route.removeprefix(ARTIFACT_ROUTE)
            if Path(filename).name == filename and filename.endswith(".hyabundle"):
                return str(self.artifacts / filename)
        return super().translate_path(path)

    def log_request(self, code="-", size="-"):
        self.requests.append({"path": self.path, "status": code})


def retired_symbols(path):
    # The source guard also scans this script for active references.
    suffix = rb"_v" + rb"2"
    pattern = re.compile(
        rb"hya_native_(?:abi|register|with_runtime|share_deadline)" + suffix
        + rb"|export_native_bundle" + suffix
    )
    return sorted({match.decode() for match in pattern.findall(path.read_bytes())})


def verify_archives(registry, artifacts, profile, tmp, target):
    darwin = target.endswith("-apple-darwin")
    suffix = ".dylib" if darwin else ".so"
    nm = ["nm", "-gU"] if darwin else ["nm", "-D", "--defined-only"]
    libraries = []
    for pin in profile:
        name, version = pin.rsplit("@", 1)
        bundle = read_json(registry / "v2/bundles" / f"{name}.json")
        release = next(row for row in bundle["versions"] if row["version"] == version)
        if release["runtime_kind"] != "native":
            continue
        archive = next((row for row in release["artifacts"] if row["target"] == target), None)
        if archive is None:
            raise ValueError(f"{pin} has no native artifact for {target}")
        if archive["abi_major"] != 3:
            raise ValueError(f"{pin} declares ABI {archive['abi_major']}")
        library = tmp / f"bundle{suffix}"
        with library.open("wb") as stream:
            subprocess.run(
                [shutil.which("7z") or "7zz", "x", "-so", "-r",
                 artifacts / archive["filename"], f"*{suffix}"],
                check=True, stdout=stream,
            )
        exports = {line.split()[-1] for line in run(*nm, library).splitlines() if line.strip()}
        if darwin:
            exports = {symbol.removeprefix("_") for symbol in exports}
        retired = retired_symbols(library)
        if "hya_v3_entry" not in exports or retired:
            raise ValueError(f"{pin} failed native symbol verification: {retired}")
        libraries.append({"bundle": name, "version": version, "abi_major": 3,
                          "entry": "hya_v3_entry", "retired_symbols": retired,
                          "archive_sha256": archive["sha256"]})
    return libraries


def sign_registry(registry, archives, scratch, root):
    """Use the host CLI tests' Fulcio/Rekor fixture for an isolated registry."""
    destination = scratch / "registry"
    for directory in (".well-known", "v2"):
        shutil.copytree(registry / directory, destination / directory)
    (destination / "v2/artifacts").mkdir(exist_ok=True)
    signer = scratch / "signer"
    (signer / "src").mkdir(parents=True)
    shutil.copyfile(
        ROOT / "crates/hya-backend/src/bundle_tooling/cli/install/tests/sigstore_fixture.rs",
        signer / "src/sigstore_fixture.rs",
    )
    (signer / "src/main.rs").write_text(SIGNER)
    (signer / "Cargo.toml").write_text(
        '[workspace]\n[package]\nname = "ht19-test-signer"\nversion = "0.0.0"\nedition = "2024"\n'
        '[dependencies]\nbase64 = "0.22"\nhex = "0.4"\nrcgen = "0.13.2"\n'
        'ring = "0.17"\nserde_json = "1"\nserde_json_canonicalizer = "0.4"\n'
        'sha2 = "0.10"\nx509-cert = "0.2"\n'
    )
    advisories = destination / "v2/advisories.json"
    pairs = [advisories, advisories.with_suffix(".json.sigstore.json")]
    signed = set()
    for manifest in sorted((destination / "v2/bundles").glob("*/*.json")):
        metadata = read_json(manifest)
        metadata["trust_tier"] = "official"
        for release in metadata["versions"]:
            for artifact in release["artifacts"]:
                filename = artifact["filename"]
                proof = filename + ".sigstore.json"
                artifact["sigstore_bundle_url"] = "v2/artifacts/" + proof
                if filename not in signed:
                    pairs.extend((archives / filename, destination / "v2/artifacts" / proof))
                    signed.add(filename)
        manifest.write_text(json.dumps(metadata, indent=2) + "\n")
    if signed != {archive.name for archive in archives.glob("*.hyabundle")} or len(signed) != 31:
        raise ValueError("scratch registry must sign the 31 matching input archives")
    index = destination / "v2/index.json"
    metadata = read_json(index)
    for bundle in metadata["bundles"]:
        bundle["trust_tier"] = "official"
    index.write_text(json.dumps(metadata, indent=2) + "\n")
    env = {**os.environ, "CARGO_TARGET_DIR": str(ROOT / "target")}
    subprocess.run(["cargo", "run", "--quiet", "--offline",
                    "--manifest-path", signer / "Cargo.toml", "--", root, advisories, *pairs],
                   check=True, env=env, cwd=scratch)
    return destination, len(signed)


def install(args, tmp):
    target = json.loads(run(args.hya, "abi", "info", "--json", cwd=tmp))["target"]
    root = args.home / "test-trust-root.json"
    registry, archives_signed = sign_registry(args.registry, args.artifacts, tmp, root)
    profile = read_json(registry / "v2/profiles/default.json")["bundles"]
    if len(profile) != 21:
        raise ValueError(f"expected 21 profile entries, got {len(profile)}")
    requests = []
    handler = functools.partial(Registry, registry=registry, artifacts=args.artifacts,
                                requests=requests)
    with http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler) as server:
        with_server = threading.Thread(target=server.serve_forever)
        with_server.start()
        url = f"http://127.0.0.1:{server.server_port}"
        env = {
            **os.environ, "HYA_HOME": str(args.home), "HYA_REGISTRY_URL": url,
            "HYA_SIGSTORE_TRUSTED_ROOT": str(root),
            "HYA_DISABLE_LOCAL_DISCOVERY": "1", "HYA_DISABLE_MODELS_FETCH": "1",
        }
        try:
            command = [str(args.hya), "bundle", "install", "--profile", "default", "-y"]
            transcript = run(*command, cwd=tmp, env=env)
            inventory = json.loads(run(args.hya, "bundle", "list", "--scope", "user",
                                       "--json", cwd=tmp, env=env))
        finally:
            server.shutdown()
            with_server.join()
    if sorted(profile) != sorted(f"{row['name']}@{row['version']}" for row in inventory):
        raise ValueError("installed inventory differs from the default profile pins")
    paths = [urlsplit(row["path"]).path for row in requests if row["status"] == 200]
    if ("/.well-known/hya-registry-v2.json" not in paths
            or "/v2/profiles/default.json" not in paths
            or "/v2/advisories.json.sigstore.json" not in paths
            or len({p for p in paths if p.startswith(ARTIFACT_ROUTE) and
                    p.endswith(".hyabundle")}) != len(profile)
            or len({p for p in paths if p.startswith(ARTIFACT_ROUTE) and
                    p.endswith(".sigstore.json")}) != len(profile)):
        raise ValueError("HTTP trace does not show v2 discovery, profile and all artifact downloads")
    db = args.home / "data/bundles/registry.sqlite3"
    with sqlite3.connect(db.as_uri() + "?mode=ro", uri=True) as conn:
        provenance = dict(conn.execute("SELECT bundle_id, trust_tier FROM installed_bundle"))
    if len(provenance) != len(profile) or set(provenance.values()) != {"official"}:
        raise ValueError("the host did not verify the installed profile as official")
    source_check = run("bash", ".github/scripts/check-retired-native-abi.sh", cwd=ROOT).strip()
    retired = retired_symbols(args.hya)
    if retired:
        raise ValueError(f"retired native symbols in host executable: {retired}")
    with args.hya.open("rb") as binary:
        digest = hashlib.file_digest(binary, "sha256").hexdigest()
    return {
        "schema_version": 1,
        "revision": run("git", "rev-parse", "HEAD", cwd=ROOT).strip(),
        "hya_sha256": digest,
        "trust_root": "isolated Fulcio/Rekor test fixture",
        "signed_archives": archives_signed,
        "install_command": command,
        "install_transcript": transcript,
        "inventory": inventory,
        "installed_provenance": provenance,
        "requests": requests,
        "native_archives": verify_archives(args.registry, args.artifacts, profile, tmp, target),
        "host_retired_symbols": retired,
        "source_abi_check": source_check,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    install_parser = commands.add_parser("install")
    install_parser.add_argument("--registry", type=Path, required=True)
    install_parser.add_argument("--artifacts", type=Path, required=True)
    for name in ("repeat", "soak"):
        commands.add_parser(name, help="Retired. Use scripts/bench-stress.py for current coverage.")
    install_parser.add_argument("--hya", type=Path, default=ROOT / "target/release/hya")
    install_parser.add_argument("--home", type=Path, required=True,
                                help="Isolated HYA_HOME containing the signed offline registry")
    install_parser.add_argument("--out", type=Path, required=True)
    args, rest = parser.parse_known_args()
    if args.command in ("repeat", "soak"):
        parser.error(
            "HT-19.1 load runs were retired with their driver. "
            "Run python3 scripts/bench-stress.py --out /tmp/hya-bench.json "
            "for current benchmark coverage."
        )
    if rest:
        parser.error("unrecognized arguments: " + " ".join(rest))
    for key in ("hya", "registry", "artifacts", "home"):
        setattr(args, key, getattr(args, key).resolve())
    args.home.mkdir(parents=True)
    with tempfile.TemporaryDirectory(prefix="hya-ht19-registry-") as directory:
        evidence = install(args, Path(directory))
    args.out.write_text(json.dumps(evidence, indent=2) + "\n")
    print(f"Installed {len(evidence['inventory'])} bundles; "
          f"verified {len(evidence['native_archives'])} ABI v3 libraries")


if __name__ == "__main__":
    main()
