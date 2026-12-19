#!/usr/bin/env python3
"""Tests for scripts/package-sdk-components.py (standard library only)."""
import json
import re
import subprocess
import sys
import tarfile
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts/package-sdk-components.py"


def sdk_version():
    text = (ROOT / "crates/hya-bundle-sdk/Cargo.toml").read_text(encoding="utf-8")
    return re.search(r'(?m)^version\s*=\s*"([^"]+)"', text).group(1)


def pack(out):
    subprocess.run([sys.executable, "-B", str(SCRIPT), "--out", str(out)],
                   cwd=ROOT, check=True, stdout=subprocess.DEVNULL)
    return sorted(out.iterdir())


def read_archive(path):
    with tarfile.open(path, "r:gz") as tar:
        return {m.name: tar.extractfile(m).read() for m in tar.getmembers() if m.isfile()}


class PackageSdkComponentsTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.version = sdk_version()
        cls.tmp = tempfile.TemporaryDirectory(prefix="hya-sdk-components-test-")
        cls.out = Path(cls.tmp.name)
        cls.paths = pack(cls.out)
        cls.client = read_archive(cls.out / f"hya-client-sdk-{cls.version}.tar.gz")
        cls.tui = read_archive(cls.out / f"hya-tui-sdk-{cls.version}.tar.gz")

    @classmethod
    def tearDownClass(cls):
        cls.tmp.cleanup()

    def test_outputs_only_client_and_tui(self):
        self.assertEqual([p.name for p in self.paths], sorted([
            f"hya-client-sdk-{self.version}.tar.gz",
            f"hya-tui-sdk-{self.version}.tar.gz",
        ]))

    def test_manifests(self):
        for files, component in ((self.client, "client"), (self.tui, "tui")):
            self.assertEqual(json.loads(files["sdk-manifest.json"]), {
                "sdk_version": self.version, "component": component,
            })

    def test_tui_root_layout_and_compatibility_version(self):
        for name in ("package.json", "bun.lock", "src/main.ts", "src/index.ts"):
            self.assertIn(name, self.tui)
        package = json.loads(self.tui["package.json"])
        self.assertEqual(package["name"], "@hya/tui-sdk")
        self.assertEqual(package["version"], "2.1.0")
        self.assertEqual(self.tui["package.json"],
                         (ROOT / "packages/hya-tui-sdk/package.json").read_bytes())
        self.assertEqual(self.tui["bun.lock"],
                         (ROOT / "packages/hya-tui-sdk/bun.lock").read_bytes())
        self.assertNotIn("test/basic-tui-components.test.ts", self.tui)

    def test_client_workspace_layout(self):
        for name in ("Cargo.toml", "Cargo.lock", "rust-toolchain.toml",
                     "crates/hya-api/Cargo.toml", "crates/hya-api/build.rs",
                     "crates/hya-api/src/lib.rs", "crates/hya-api/src/sdk/mod.rs",
                     "crates/hya-proto-build/Cargo.toml",
                     "crates/hya-protojson/Cargo.toml",
                     "proto/hya/v2/session.proto"):
            self.assertIn(name, self.client)
        workspace = self.client["Cargo.toml"].decode()
        self.assertIn('"crates/hya-api"', workspace)
        self.assertIn('"crates/hya-proto-build"', workspace)
        self.assertIn('"crates/hya-protojson"', workspace)
        self.assertIn('client = [', self.client["crates/hya-api/Cargo.toml"].decode())
        self.assertNotIn("hya-backend", workspace)
        self.assertNotIn("proto/hya/native", "\n".join(self.client))
        lock = self.client["Cargo.lock"].decode()
        self.assertIn('name = "hya-api"', lock)
        self.assertNotIn('name = "hya-backend"', lock)

    def test_no_host_paths_or_node_modules(self):
        host = str(ROOT)
        for name, files in (("client", self.client), ("tui", self.tui)):
            for path, data in files.items():
                self.assertFalse(path.startswith("/") or ".." in path.split("/"), path)
                self.assertNotIn("node_modules/", path)
                self.assertNotIn("__pycache__", path)
                with self.subTest(archive=name, path=path):
                    self.assertNotIn(host.encode(), data)
                    self.assertNotIn(b"/Volumes/", data)

    def test_deterministic_archives(self):
        with tempfile.TemporaryDirectory(prefix="hya-sdk-components-det-") as other:
            paths = pack(Path(other))
            for path in paths:
                first = (self.out / path.name).read_bytes()
                self.assertEqual(first, path.read_bytes(), path.name)


if __name__ == "__main__":
    unittest.main()
