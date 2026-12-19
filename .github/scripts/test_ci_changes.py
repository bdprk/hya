#!/usr/bin/env python3
"""Unit tests for `.github/scripts/ci_changes.py`, `release_ci.py`, and workflow invariants."""

from __future__ import annotations

import base64
import hashlib
import io
import json
import os
import pathlib
import re
import runpy
import subprocess
import sys
import tarfile
import tempfile
import textwrap
import tomllib
import unittest
import urllib.error
import urllib.parse
import zipfile
from typing import Any
from unittest import mock

try:
    import yaml
except ImportError:  # pragma: no cover
    yaml = None

from check_repo_text import package_ring_violations
from check_web import collect_ids, iter_html_refs
from ci_changes import (
    ALL_SCOPES,
    ScopeResult,
    classify_paths,
    compute_rust_inputs_hash,
    main as ci_changes_main,
    resolve_head_sha,
)
import release_ci


class ClassifyPathsTests(unittest.TestCase):
    def test_scope_result_derived_properties(self) -> None:
        self.assertEqual(
            ScopeResult().as_dict(),
            {"rust": False, "frontend": False, "build_bin": False, "tui": False, "docs": False, "abi_v3": False},
        )
        for res, build_bin, tui in [
            (ScopeResult(docs=True), False, False),
            (ScopeResult(frontend=True), True, True),
            (ScopeResult(rust=True), True, True),
            (ALL_SCOPES, True, True),
        ]:
            with self.subTest(res=res):
                self.assertEqual(res.build_bin, build_bin)
                self.assertEqual(res.tui, tui)

    def test_classify_paths_table(self) -> None:
        exact_cases: list[tuple[list[str], ScopeResult]] = [
            (["public/index.html", "public/style.css", "public/assets/hya-logo.png"], ScopeResult(docs=True)),
            (["docs/site/astro.config.mjs", "docs/assets/guide.svg"], ScopeResult(docs=True)),
            (["docs/guide/workflows.md", "docs/site/astro.config.mjs"], ScopeResult(rust=True, docs=True)),
            (["docs/extend/native-abi-compatibility.md"], ScopeResult(rust=True, docs=True)),
            (["docs/reference/config.md"], ScopeResult(rust=True, docs=True)),
            (["scripts/hya-install.sh"], ScopeResult(rust=True, docs=True)),
            (["public/index.html", "docs/README.md"], ScopeResult(rust=True, docs=True)),
            ([".github/workflows/docs.yml"], ScopeResult(docs=True)),
            ([".github/scripts/check_web.py"], ScopeResult(docs=True)),
            (
                ["README.md", "AGENTS.md", ".agents/spec/index.md", ".planning/note.md", ".github/workflows/install-smoke.yml"],
                ScopeResult(),
            ),
            (
                [
                    "packages/hya-tui/src/app.tsx",
                    "packages/hya-tui/package.json",
                    "packages/hya-tui-web/src/main.ts",
                    "packages/hya-tui-web/package.json",
                    "packages/hya-tui-sdk/src/main.ts",
                    "packages/hya-tui-sdk/package.json",
                ],
                ScopeResult(frontend=True),
            ),
            (["crates/hya-e2e/src/lib.rs", "crates/xtask/src/main.rs"], ScopeResult(rust=True)),
            (["crates/hya-store/src/store/mod.rs"], ScopeResult(rust=True)),
            (["crates/hya-engine/src/engine/mod.rs"], ScopeResult(rust=True)),
            (["crates/hya-providers/src/provider/anthropic.rs"], ScopeResult(rust=True)),
            (["crates/hya-backend/src/main.rs"], ScopeResult(rust=True)),
            (["crates/hya-code-mode/src/code_mode/mod.rs"], ScopeResult(rust=True)),
            (["CHANGELOG.md"], ScopeResult(rust=True)),
            (["proto/hya/v2/session.proto"], ScopeResult(rust=True, frontend=True, docs=True)),
            (["crates/hya-proto-build/src/codegen.rs"], ScopeResult(rust=True, frontend=True, docs=True, abi_v3=True)),
            (["crates/hya-proto-build/src/v2_contract.rs"], ScopeResult(rust=True, frontend=True, docs=True, abi_v3=True)),
            (["proto/hya/v1/session.proto"], ScopeResult(rust=True, frontend=True, docs=True)),
            (["proto/hya/native/v3/host.proto"], ScopeResult(rust=True, frontend=True, abi_v3=True)),
            (["crates/hya-native-v3-wire/include/hya_bundle.h"], ScopeResult(rust=True, frontend=True, abi_v3=True)),
            (["docs/protocol/openapi.json"], ScopeResult(rust=True, docs=True)),
            (["public/schema/v3/config.json"], ScopeResult(rust=True, docs=True)),
            ([".cargo/config.toml"], ScopeResult(rust=True, abi_v3=True)),
            ([".github/workflows/ci.yml"], ALL_SCOPES),
            (["packages/hya-new-client/package.json"], ScopeResult(rust=True, frontend=True)),
            (["new-crate/src/lib.rs"], ScopeResult(rust=True, frontend=True)),
        ]
        for paths, expected in exact_cases:
            with self.subTest(paths=paths):
                self.assertEqual(classify_paths(paths), expected)

        for contract_path in [
            "crates/hya-backend/src/server/assembly.rs",
            "crates/hya-server/src/server/v2/core.rs",
            "crates/hya-api/src/lib.rs",
            "crates/hya-protojson/src/lib.rs",
            "crates/hya-proto-build/src/protojson.rs",
            "crates/hya-domain/src/domain/event.rs",
            "crates/hya-backend/src/frontend.rs",
            "crates/hya-plugin-wire/src/messages.rs",
            "crates/hya-tool-runtime/src/tool/permission/mod.rs",
            "tests/fixtures/hook-wire.json",
            "packages/hya-plugin-protocol/src/stdio.ts",
            "crates/hya-plugin-bun/adapter/src/main.ts",
            "crates/hya-plugin-claude/adapter/src/main.ts",
            "versions.toml",
            "packages/hya-tui/frontend-version.ts",
            "packages/hya-tui/src/operations.json",
        ]:
            with self.subTest(contract_path=contract_path):
                res = classify_paths([contract_path])
                self.assertTrue(res.rust and res.frontend and res.build_bin and res.tui)

        for abi_path in [
            "crates/hya-abi-v3-conformance/src/bin/hya-abi-v3-conformance.rs",
            "crates/hya-abi-v3-conformance/tests/it/main.rs",
            "crates/hya-domain/src/domain/event.rs",
            "crates/hya-native-v3-host/src/tool_loader/v3/host_services.rs",
            "crates/hya-native-v3-transport/src/conduit.rs",
            "crates/hya-native-v3-host/tests/fixtures/v3_rpc.c",
            "crates/hya-bundle-sdk/src/test_host/conduits.rs",
            "crates/hya-bus/src/lib.rs",
            "crates/hya-app/tests/fixtures/bus/roundtrip.rs",
            "crates/hya-abi-v3-conformance/tests/fixtures/bus/client.rs",
            "tests/fixtures/bus_contract.rs",
            "crates/hya-app/src/app/native_v3/bus/provider.rs",
            "crates/hya-app/src/app/native_rpc/instance.rs",
            "crates/hya-app/src/app/native_generation/bus.rs",
            "crates/hya-app/src/app/host_runtime/bus/policy.rs",
            "crates/hya-runtime-catalog/src/hya_bus.rs",
            "crates/hya-runtime-catalog/src/runtime_registry/directory.rs",
            "crates/hya-engine/src/engine/engine/hya_bus.rs",
            "crates/hya-native-v3-wire/src/ffi.rs",
            "crates/hya-app/src/app/native_rpc.rs",
            "crates/hya-app/src/app/native_generation.rs",
            "crates/hya-app/tests/fixtures/test_v3_host_peer.rs",
            "crates/hya-app/tests/fixtures/test_v3_provider_peer.rs",
            "crates/hya-app/src/app/native_v3.rs",
            "crates/hya-app/src/app/host_runtime.rs",
            "crates/hya-app/src/app/host_runtime/turns.rs",
            "crates/hya-tool-runtime/src/tool/host_runtime.rs",
            "crates/hya-tool-runtime/src/tool/host_runtime/ports.rs",
            "crates/hya-bundle-catalog/src/bundle/native_v3.rs",
            ".github/scripts/abi-v3-matrix.sh",
            ".github/scripts/abi-v3-source.py",
            "crates/hya-backend/src/bundle_tooling/registry/source_build/sdk.rs",
            "crates/hya-backend/tests/fixtures/cli-driver-example/native/src/lib.rs",
            ".github/scripts/abi-v3-release-matrix.py",
            ".github/scripts/release_ci.py",
            ".github/workflows/release.yml",
            ".github/actions/setup-rust/action.yml",
            "crates/xtask/src/package_abi_v3_sdk.rs",
            "crates/xtask/src/gen_native.rs",
            "crates/xtask/src/native_policy.rs",
            "crates/xtask/src/abi_v3/mod.rs",
            "crates/xtask/src/workspace.rs",
            "Cargo.lock",
            "rust-toolchain.toml",
        ]:
            with self.subTest(abi_path=abi_path):
                self.assertTrue(classify_paths([abi_path]).abi_v3)

        self.assertEqual(
            classify_paths([".github/scripts/release_ci.py"]),
            classify_paths([".github/workflows/release.yml"]),
        )
        self.assertEqual(classify_paths([".github/scripts/release_ci.py"]), ScopeResult(abi_v3=True))


class HeadShaFallbackTests(unittest.TestCase):
    def test_resolve_head_sha_and_push_fallback_outputs(self) -> None:
        self.assertEqual(resolve_head_sha({"PR_HEAD_SHA": "", "GITHUB_SHA": "abc123"}), "abc123")
        self.assertEqual(resolve_head_sha({"PR_HEAD_SHA": "prhead999", "GITHUB_SHA": "abc123"}), "prhead999")
        self.assertEqual(resolve_head_sha({"GITHUB_SHA": "abc123"}), "abc123")

        with tempfile.TemporaryDirectory() as tmp:
            out_file = pathlib.Path(tmp) / "github_output.txt"
            env = {
                "GITHUB_EVENT_NAME": "push",
                "PR_BASE_SHA": "",
                "PR_HEAD_SHA": "",
                "GITHUB_SHA": "headsha456",
                "PUSH_BEFORE_SHA": "beforesha123",
                "GITHUB_OUTPUT": str(out_file),
            }
            with (
                mock.patch.dict(os.environ, env, clear=True),
                mock.patch("ci_changes.compute_rust_inputs_hash", return_value="a" * 32),
                mock.patch("ci_changes.collect_changed_files", return_value=(["docs/page.md"], "push diff")) as collect_mock,
            ):
                rc = ci_changes_main([])

            self.assertEqual(rc, 0)
            collect_mock.assert_called_once_with("push", "", "headsha456", "beforesha123")
            outputs = dict(
                line.split("=", 1)
                for line in out_file.read_text(encoding="utf-8").splitlines()
                if "=" in line
            )
            self.assertEqual(
                outputs,
                {
                    "rust": "true",
                    "frontend": "false",
                    "build_bin": "true",
                    "tui": "true",
                    "docs": "true",
                    "abi_v3": "false",
                    "rust_hash": "a" * 32,
                },
            )


class RustInputsHashTests(unittest.TestCase):
    def test_hash_invalidates_on_cargo_config_workflow_recipe_and_env_but_not_frontend(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = pathlib.Path(tmp) / "repo"
            repo.mkdir()

            def git(*args: str) -> str:
                return subprocess.check_output(["git", *args], cwd=repo, text=True).strip()

            git("init", "-b", "main")
            git("config", "user.email", "ci@example.com")
            git("config", "user.name", "CI")

            (repo / ".cargo").mkdir(parents=True)
            (repo / ".cargo/config.toml").write_text("[alias]\n", encoding="utf-8")
            (repo / ".github/workflows").mkdir(parents=True)
            (repo / ".github/workflows/ci.yml").write_text("env:\n  RUSTFLAGS: '-D warnings'\n", encoding="utf-8")
            (repo / ".github/actions/setup-rust").mkdir(parents=True)
            (repo / ".github/actions/setup-rust/action.yml").write_text("name: setup-rust\n", encoding="utf-8")
            (repo / "Cargo.toml").write_text("[workspace]\n", encoding="utf-8")
            (repo / "packages/hya-tui/src").mkdir(parents=True)
            (repo / "packages/hya-tui/src/app.tsx").write_text("export const v = 1;\n", encoding="utf-8")
            git("add", ".")
            git("commit", "-m", "chore: init")

            base_env = {
                "RUSTFLAGS": "-D warnings",
                "CARGO_PROFILE_DEV_DEBUG": "0",
                "CARGO_PROFILE_TEST_DEBUG": "0",
            }
            orig_cwd = os.getcwd()
            try:
                os.chdir(repo)
                h_base = compute_rust_inputs_hash(base_env)
                self.assertEqual(len(h_base), 32)
                self.assertNotEqual(compute_rust_inputs_hash({**base_env, "RUSTFLAGS": "-D warnings -C target-cpu=native"}), h_base)
                self.assertNotEqual(compute_rust_inputs_hash({**base_env, "CARGO_PROFILE_DEV_DEBUG": "1"}), h_base)

                (repo / ".cargo/config.toml").write_text('[target.x86_64-unknown-linux-gnu]\nrustflags = []\n', encoding="utf-8")
                git("add", ".cargo/config.toml")
                git("commit", "-m", "build: update cargo config")
                h_cargo = compute_rust_inputs_hash(base_env)
                self.assertNotEqual(h_cargo, h_base)

                (repo / ".github/workflows/ci.yml").write_text("env:\n  RUSTFLAGS: '-D warnings -C opt-level=1'\n", encoding="utf-8")
                git("add", ".github/workflows/ci.yml")
                git("commit", "-m", "ci: tweak rustflags")
                h_workflow = compute_rust_inputs_hash(base_env)
                self.assertNotEqual(h_workflow, h_cargo)

                (repo / ".github/actions/setup-rust/action.yml").write_text("name: setup-rust\n# v2\n", encoding="utf-8")
                git("add", ".github/actions/setup-rust/action.yml")
                git("commit", "-m", "ci: update setup-rust")
                h_action = compute_rust_inputs_hash(base_env)
                self.assertNotEqual(h_action, h_workflow)

                (repo / "packages/hya-tui/src/app.tsx").write_text("export const v = 2;\n", encoding="utf-8")
                git("add", "packages/hya-tui/src/app.tsx")
                git("commit", "-m", "feat(tui): edit app")
                self.assertEqual(compute_rust_inputs_hash(base_env), h_action)
            finally:
                os.chdir(orig_cwd)


class CiGateScriptTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        ci_yml = (pathlib.Path(__file__).resolve().parents[1] / "workflows/ci.yml").read_text(encoding="utf-8")
        match = re.search(r"python3 - <<'PY'\n(.*?)\n[ \t]+PY\b", ci_yml, re.S)
        assert match is not None, "could not locate inline ci-gate Python script in .github/workflows/ci.yml"
        cls.gate_code = compile(textwrap.dedent(match.group(1)), "ci.yml:ci-gate", "exec")

    def run_gate(self, needs: dict[str, object]) -> tuple[int, str]:
        stderr_buf = io.StringIO()
        stdout_buf = io.StringIO()
        with (
            mock.patch.dict(os.environ, {"NEEDS_JSON": json.dumps(needs)}, clear=False),
            mock.patch.object(sys, "stderr", stderr_buf),
            mock.patch.object(sys, "stdout", stdout_buf),
        ):
            try:
                exec(self.gate_code, {"__name__": "__main__"})
            except SystemExit as exc:
                code = exc.code if isinstance(exc.code, int) else 1
                return code, stderr_buf.getvalue()
        return 0, stderr_buf.getvalue()

    @staticmethod
    def make_needs(
        *,
        rust: str = "false",
        frontend: str = "false",
        build_bin: str = "false",
        tui: str = "false",
        docs: str = "false",
        abi_v3: str = "false",
        results: dict[str, str] | None = None,
        build_bin_outputs: dict[str, str] | None = None,
        drop_outputs: tuple[str, ...] = (),
    ) -> dict[str, object]:
        outputs = {"rust": rust, "frontend": frontend, "build_bin": build_bin, "tui": tui, "docs": docs, "abi_v3": abi_v3}
        outputs["sdk_change"] = "unchanged"
        for key in drop_outputs:
            outputs.pop(key, None)
        res = {
            "changes": "success",
            "sdk-compatibility": "success",
            "darwin-lint": "skipped",
            "build-bin": "skipped",
            "frontend": "skipped",
            "tui": "skipped",
            "docs": "skipped",
            **(results or {}),
        }
        payload: dict[str, object] = {name: {"result": result, "outputs": {}} for name, result in res.items()}
        payload["changes"] = {"result": res["changes"], "outputs": outputs}
        if build_bin_outputs is not None:
            payload["build-bin"] = {"result": res["build-bin"], "outputs": build_bin_outputs}
        return payload

    def test_accepts_valid_rust_frontend_docs_and_metadocs_paths(self) -> None:
        for needs in (
            self.make_needs(rust="true", build_bin="true", tui="true", results={"darwin-lint": "success", "build-bin": "success"}, build_bin_outputs={"pty_outcome": "success"}),
            self.make_needs(frontend="true", build_bin="true", tui="true", results={"frontend": "success", "build-bin": "success", "tui": "success"}, build_bin_outputs={"pty_outcome": "skipped"}),
            self.make_needs(docs="true", results={"docs": "success"}),
            self.make_needs(),
        ):
            rc, err = self.run_gate(needs)
            self.assertEqual(rc, 0, err)

    def test_rejects_missing_or_invalid_changes_outputs(self) -> None:
        rc, err = self.run_gate(self.make_needs(drop_outputs=("rust",)))
        self.assertNotEqual(rc, 0)
        self.assertIn("missing or non-boolean", err)

        rc, err = self.run_gate(self.make_needs(tui=""))
        self.assertNotEqual(rc, 0)
        self.assertIn("missing or non-boolean", err)

    def test_requires_sdk_result_even_on_the_first_major(self) -> None:
        for status in ('failure', 'skipped', 'cancelled', None):
            needs = self.make_needs()
            needs['changes']['outputs']['sdk_change'] = 'major'
            if status is None:
                del needs['sdk-compatibility']
            else:
                needs['sdk-compatibility']['result'] = status
            self.assertNotEqual(self.run_gate(needs)[0], 0)
        self.assertNotEqual(self.run_gate(self.make_needs(drop_outputs=('sdk_change',)))[0], 0)

    def test_rejects_inconsistent_scope_outputs(self) -> None:
        rc, err = self.run_gate(self.make_needs(rust="true", build_bin="true", tui="false", results={"darwin-lint": "success", "build-bin": "success"}))
        self.assertNotEqual(rc, 0)
        self.assertIn("inconsistent", err)

    def test_rejects_skipped_required_jobs_and_skipped_colocated_pty(self) -> None:
        rc, err = self.run_gate(self.make_needs(rust="true", build_bin="true", tui="true", results={"darwin-lint": "success", "build-bin": "skipped"}))
        self.assertNotEqual(rc, 0)
        self.assertIn("build-bin", err)

        rc, err = self.run_gate(self.make_needs(rust="true", build_bin="true", tui="true", results={"darwin-lint": "success", "build-bin": "success"}, build_bin_outputs={"pty_outcome": "skipped"}))
        self.assertNotEqual(rc, 0)
        self.assertIn("co-located PTY", err)

        rc, err = self.run_gate(self.make_needs(frontend="true", build_bin="true", tui="true", results={"frontend": "success", "build-bin": "success", "tui": "skipped"}))
        self.assertNotEqual(rc, 0)
        self.assertIn("tui", err)

        extra = self.make_needs()
        extra["mystery-job"] = {"result": "skipped", "outputs": {}}
        rc, err = self.run_gate(extra)
        self.assertNotEqual(rc, 0)
        self.assertIn("mystery-job", err)


class PackageRingCheckTests(unittest.TestCase):
    def test_repo_packages_pass_ring_check(self) -> None:
        self.assertEqual(package_ring_violations(), [])

    def test_unmapped_package_and_forbidden_dep_are_flagged(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            (root / "crates/xtask").mkdir(parents=True)
            (root / "crates/xtask/boundary.toml").write_text(
                '[rings]\nr0 = []\nr1 = []\nr2 = []\nentry = ["crates/hya-backend"]\n'
                'clients = ["packages/hya-tui"]\nbundle_sdk = []\nrepo_tooling = []\n',
                encoding="utf-8",
            )
            (root / "crates/hya-backend").mkdir(parents=True)
            (root / "packages/hya-tui").mkdir(parents=True)
            (root / "packages/hya-tui/package.json").write_text(
                '{"name": "@hya/tui", "dependencies": {"bad": "file:../../crates/hya-backend"}}',
                encoding="utf-8",
            )
            (root / "packages/unmapped-pkg").mkdir(parents=True)
            problems = package_ring_violations(root)
            self.assertTrue(any("unmapped-pkg" in p for p in problems), problems)
            self.assertTrue(any("may not depend on bad" in p for p in problems), problems)


class CheckWebHelpersTests(unittest.TestCase):
    def test_collect_ids_ignores_inert_templates_and_comments(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            page = pathlib.Path(tmp) / "index.html"
            page.write_text(
                '<section id="live"></section><!-- <div id="commented"></div> -->'
                '<template class="section-media"><div id="inside-tpl"></div></template>',
                encoding="utf-8",
            )
            self.assertEqual(collect_ids(page), {"live"})

    def test_iter_html_refs_includes_template_assets_and_srcset(self) -> None:
        html = '<a href="#live"></a><template><img src="assets/a.webp" srcset="assets/a-1x.webp 1x, assets/a-2x.webp 2x"></template>'
        self.assertEqual(iter_html_refs(html), ["#live", "assets/a.webp", "assets/a-1x.webp", "assets/a-2x.webp"])


REPO = pathlib.Path(__file__).resolve().parents[2]


def repo_text(rel: str) -> str:
    return (REPO / rel).read_text(encoding="utf-8")


def job_block(workflow: str, job: str) -> str:
    match = re.search(rf"(?m)^  {re.escape(job)}:\n((?:(?:    .*)?\n)*)", workflow)
    assert match is not None, f"job {job} not found"
    return match.group(1)


class MockGitHubClient:
    """Fast in-process GitHubClient double recording every REST call."""

    def __init__(
        self,
        *,
        repo: str = "chrono-foundry/hya",
        api_url: str = "https://api.mock.test",
        routes: dict[str, Any] | None = None,
        request_handler: Any = None,
    ) -> None:
        self.repo = repo
        self.api_url = api_url
        self.api_base = f"{api_url}/repos/{repo}"
        self.token = "mock-token"
        self.routes: dict[str, Any] = routes or {}
        self.request_handler = request_handler
        self.gets: list[str] = []
        self.mutations: list[tuple[str, str, Any]] = []

    def get(
        self,
        path: str,
        *,
        mode: str = "json",
        allow_404: bool = False,
        optional: bool = False,
        full_url: str | None = None,
        accept: str | None = None,
        timeout: int = 30,
    ) -> Any:
        key = full_url if full_url is not None else path
        self.gets.append(key)
        val = self.routes.get(key)
        if callable(val):
            val = val(key, mode)
        if isinstance(val, Exception):
            if isinstance(val, release_ci.GitHubAPIError):
                if optional or (allow_404 and val.status_code == 404):
                    return None
            elif optional:
                return None
            raise val
        if val is None:
            if optional or allow_404:
                return None
            raise release_ci.GitHubAPIError(f"GET {key} -> 404", status_code=404)
        if mode == "bytes":
            return val if isinstance(val, bytes) else (val.encode("utf-8") if isinstance(val, str) else json.dumps(val).encode("utf-8"))
        if mode == "text":
            return val.decode("utf-8") if isinstance(val, bytes) else (val if isinstance(val, str) else json.dumps(val))
        return json.loads(val.decode("utf-8")) if isinstance(val, bytes) else val

    def request(
        self,
        method: str,
        path: str | None,
        *,
        payload: Any = None,
        full_url: str | None = None,
        raw_bytes: bytes | None = None,
        content_type: str | None = None,
        allow_404: bool = False,
        timeout: int = 60,
    ) -> Any:
        key = full_url if full_url is not None else (path or "")
        self.mutations.append((method, key, payload if raw_bytes is None else len(raw_bytes)))
        if self.request_handler is None:
            raise AssertionError(f"Unexpected {method} {key}")
        try:
            return self.request_handler(method, key, payload=payload, raw_bytes=raw_bytes)
        except release_ci.GitHubAPIError as exc:
            if allow_404 and exc.status_code == 404:
                return None
            raise


class WorkflowTests(unittest.TestCase):
    def test_release_calls_install_smoke_after_publishing(self) -> None:
        smoke = repo_text(".github/workflows/install-smoke.yml")
        self.assertRegex(smoke, r"(?m)^  workflow_call:$")
        self.assertRegex(smoke, r"(?m)^  workflow_dispatch:$")
        self.assertNotRegex(smoke, r"(?m)^  release:")
        self.assertIn('test ! -d "$prefix/bundles"', smoke)
        self.assertIn("runner: macos-26\n", smoke)
        self.assertNotIn("CI_MAC_RUNNER", smoke)
        release = repo_text(".github/workflows/release.yml")
        self.assertNotRegex(release, r"(?m)^  install-smoke:$")
        self.assertNotIn("uses: ./.github/workflows/install-smoke.yml", release)

    def test_release_build_requires_tag_on_main_with_green_ci_gate(self) -> None:
        release = repo_text(".github/workflows/release.yml")
        fast_release = job_block(release, "fast-release")
        self.assertIn("      checks: read\n", fast_release)
        self.assertIn("      contents: write\n", fast_release)
        self.assertIn("      actions: read\n", fast_release)
        self.assertIn("      id-token: write\n", fast_release)
        self.assertIn("    runs-on: ubuntu-22.04\n", fast_release)
        self.assertIn("    environment: release\n", fast_release)

        gate_step = fast_release.split("- id: gate\n", 1)[1].split("\n      - ", 1)[0]
        self.assertNotIn("release_ci.py", gate_step)
        self.assertIn("compare/{sha}...main", gate_step)
        self.assertIn("actions/workflows/ci.yml/runs", gate_step)
        self.assertIn("check_name=ci-gate", gate_step)
        # Zero hardcoded prose step names from ci.yml!
        self.assertNotIn("workspace unit and integration tests", gate_step)
        self.assertNotIn("TUI real-PTY parity suite", gate_step)
        self.assertLess(
            fast_release.index("- id: gate"),
            fast_release.index("contents/.github/scripts/release_ci.py?ref=$GITHUB_SHA"),
        )
        # Cross-check the 6 required workflow_dispatch job names against `.github/workflows/ci.yml` `jobs:`.
        if yaml is not None:
            ci_jobs = set((yaml.safe_load(repo_text(".github/workflows/ci.yml")).get("jobs") or {}).keys())
            m = re.search(r"req_jobs\s*=\s*\(([^)]+)\)", gate_step)
            self.assertIsNotNone(m, "req_jobs tuple must exist in fast-release Step 1 gate")
            req_jobs = tuple(re.findall(r'"([^"]+)"', m.group(1)))
            self.assertEqual(req_jobs, ("changes", "darwin-lint", "build-bin", "frontend", "docs", "ci-gate"))
            for jname in req_jobs:
                self.assertIn(jname, ci_jobs, f"req_jobs entry {jname!r} drifted from ci.yml jobs {sorted(ci_jobs)}")

        # No duplicate Step 1 in fallback-release or duplicate ci-gate in release_ci.py.
        fallback = job_block(release, "fallback-release")
        self.assertNotIn("Validate release tag and main ci-gate", fallback)
        self.assertIn("VERSION: ${{ needs.fast-release.outputs.version }}", fallback)
        release_script = repo_text(".github/scripts/release_ci.py")
        self.assertNotIn("validate_tag_on_main_and_ci_gate", release_script)
        self.assertNotIn("reconstruct_expected_abi_manifest", release_script)
        self.assertNotIn("INCOMPLETE_ADDITIVE", release_script)

    def test_all_workflow_run_steps_under_10000_chars(self) -> None:
        if yaml is None:
            self.skipTest("PyYAML not installed")
        checked = 0
        for wf_path in sorted(REPO.glob(".github/workflows/*.yml")):
            doc = yaml.safe_load(wf_path.read_text(encoding="utf-8"))
            for job_name, job in (doc.get("jobs") or {}).items():
                for idx, step in enumerate(job.get("steps") or []):
                    run_block = step.get("run")
                    if run_block is None:
                        continue
                    checked += 1
                    self.assertLess(len(run_block), 10000, f"{wf_path.name}:{job_name}:step[{idx}] too long")
        self.assertGreater(checked, 10)

    def test_sdk_tools_ship_the_release_host_checked_by_conformance(self) -> None:
        sdk = job_block(repo_text(".github/workflows/release.yml"), "sdk-build")
        build = sdk.index("cargo build --release --locked -p hya-backend --bin hya")
        verify = sdk.index("target/release/hya bundle verify --conformance")
        stage = sdk.index("cp target/debug/xtask target/release/hya tools/")
        self.assertLess(build, verify)
        self.assertLess(verify, stage)
        self.assertLess(stage, sdk.index('tar -czf "dist/hya-sdk-tools-'))

    def test_release_and_install_smoke_yaml_and_architecture(self) -> None:
        if yaml is None:
            self.skipTest("PyYAML not installed")
        release_text = repo_text(".github/workflows/release.yml")
        smoke_doc = yaml.safe_load(repo_text(".github/workflows/install-smoke.yml"))
        release_doc = yaml.safe_load(release_text)
        self.assertNotIn("gh release upload", release_text)
        self.assertNotIn(">> SHA256SUMS", release_text)
        release_script_src = repo_text(".github/scripts/release_ci.py")
        self.assertNotIn("import tomllib", release_script_src)
        compile(release_script_src, ".github/scripts/release_ci.py", "exec")

        # Zero asset DELETEs; ONLY `releases/{my_draft_id}` DELETE allowed (on HTTP 422 race).
        self.assertNotRegex(release_script_src, r'request\(\s*"DELETE",\s*f?"releases/assets/')
        delete_calls = re.findall(r'request\(\s*"DELETE"\s*,\s*([^,\)]+)', release_script_src)
        self.assertEqual(delete_calls, ['f"releases/{my_draft_id}"'])

        jobs = release_doc["jobs"]
        self.assertEqual(
            list(jobs.keys()),
            ["fast-release", "await-donor", "plan", "build", "fallback-release", "sdk-build", "sdk-publish"],
        )
        self.assertIn('      - "sdk-v[0-9]*.[0-9]*.[0-9]*"\n', release_text)
        expected_pub_conc = {"group": "release-publish", "cancel-in-progress": False, "queue": "max"}
        fast = jobs["fast-release"]
        self.assertEqual(fast["concurrency"], expected_pub_conc)
        self.assertEqual(set(fast["outputs"].keys()), {"published", "active_donor", "version"})
        self.assertIn("startsWith(github.ref_name, 'v')", fast["if"])
        self.assertLess(len(fast["steps"][0]["run"]), 4500)

        await_job = jobs["await-donor"]
        self.assertNotIn("concurrency", await_job)
        self.assertEqual(await_job["timeout-minutes"], 35)
        self.assertIn("--max-wait-seconds 1800", await_job["steps"][0]["run"])

        build = jobs["build"]
        fallback = jobs["fallback-release"]
        self.assertEqual(fallback["concurrency"], expected_pub_conc)
        self.assertEqual(jobs["sdk-publish"]["concurrency"], expected_pub_conc)
        self.assertEqual(fallback["needs"], ["fast-release", "await-donor", "build"])
        build_text = job_block(release_text, "build")
        self.assertNotIn("package-abi-v3-sdk", build_text)
        self.assertNotIn("hya-abi-v3-sdk", build_text)
        self.assertIn("ABI-SDK-SHA256SUMS-$TARGET", build_text)
        self.assertIn('"./abi-manifest-$TARGET.json"', build_text)

        def eval_expr(expr: str, ctx: dict[str, Any]) -> bool:
            py = expr.replace("&&", " and ").replace("||", " or ")
            py = re.sub(r"!(?!=)", " not ", py)
            py = re.sub(r"startsWith\(github\.ref_name,\s*'([^']+)'\)", lambda m: f"ctx['ref_name'].startswith('{m.group(1)}')", py)
            py = re.sub(r"needs\.([a-z-]+)\.outputs\.([a-z_]+)", lambda m: f"ctx['needs']['{m.group(1)}']['outputs'].get('{m.group(2)}', '')", py)
            py = re.sub(r"needs\.([a-z-]+)\.result", lambda m: f"ctx['needs']['{m.group(1)}']['result']", py)
            py = py.replace("github.ref_type", "ctx['ref_type']")
            return bool(eval(py, {"__builtins__": {}, "always": lambda: True, "cancelled": lambda: ctx["cancelled"]}, {"ctx": ctx}))

        base_ctx = {
            "ref_type": "tag",
            "ref_name": "v0.64.0",
            "cancelled": False,
            "needs": {
                "fast-release": {"result": "success", "outputs": {"published": "true", "active_donor": "false"}},
                "await-donor": {"result": "skipped", "outputs": {}},
                "plan": {"result": "skipped", "outputs": {}},
                "build": {"result": "skipped", "outputs": {}},
            },
        }
        self.assertTrue(eval_expr(fast["if"], base_ctx))
        self.assertFalse(eval_expr(await_job["if"], base_ctx))
        self.assertFalse(eval_expr(build["if"], base_ctx))
        self.assertFalse(eval_expr(fallback["if"], base_ctx))

        # SDK tag pushes must skip every host job.
        sdk_ctx = {**base_ctx, "ref_name": "sdk-v1.0.0"}
        self.assertFalse(eval_expr(fast["if"], sdk_ctx))
        self.assertFalse(eval_expr(await_job["if"], sdk_ctx))
        self.assertFalse(eval_expr(build["if"], sdk_ctx))
        self.assertFalse(eval_expr(fallback["if"], sdk_ctx))
        self.assertIn("github.ref_type != 'tag'", jobs["plan"]["if"])

        ctx_miss = {**base_ctx, "needs": {**base_ctx["needs"], "fast-release": {"result": "success", "outputs": {"published": "false", "active_donor": "false"}}}}
        self.assertFalse(eval_expr(await_job["if"], ctx_miss))
        self.assertTrue(eval_expr(build["if"], ctx_miss))
        self.assertFalse(eval_expr(fallback["if"], ctx_miss))
        self.assertTrue(eval_expr(fallback["if"], {**ctx_miss, "needs": {**ctx_miss["needs"], "build": {"result": "success", "outputs": {}}}}))

        ctx_active_hit = {
            **base_ctx,
            "needs": {
                **base_ctx["needs"],
                "fast-release": {"result": "success", "outputs": {"published": "false", "active_donor": "true"}},
                "await-donor": {"result": "success", "outputs": {"donor_ready": "true"}},
            },
        }
        self.assertTrue(eval_expr(await_job["if"], ctx_active_hit))
        self.assertFalse(eval_expr(build["if"], ctx_active_hit))
        self.assertTrue(eval_expr(fallback["if"], ctx_active_hit))

        ctx_active_miss = {**ctx_active_hit, "needs": {**ctx_active_hit["needs"], "await-donor": {"result": "success", "outputs": {"donor_ready": "false"}}}}
        self.assertTrue(eval_expr(build["if"], ctx_active_miss))
        self.assertFalse(eval_expr(fallback["if"], ctx_active_miss))
        self.assertFalse(eval_expr(fallback["if"], {**ctx_active_hit, "cancelled": True}))

        mac_entry = next(m for m in smoke_doc["jobs"]["install"]["strategy"]["matrix"]["include"] if m["target"] == "aarch64-apple-darwin")
        self.assertEqual(mac_entry["runner"], "macos-26")

    def test_ci_bun_is_checksum_pinned_like_the_release_installer(self) -> None:
        for path in [*REPO.glob(".github/workflows/*.yml"), *REPO.glob(".github/actions/*/action.yml")]:
            self.assertNotIn("bun.sh/install", path.read_text(encoding="utf-8"), path)
        sha256 = re.compile(r"\b[0-9a-f]{64}\b")
        pinned = set(sha256.findall(repo_text(".github/actions/setup-bun/action.yml")))
        self.assertEqual(len(pinned), 4)
        self.assertLessEqual(pinned, set(sha256.findall(repo_text("scripts/hya-install.sh"))))

    def test_frontend_only_changes_run_the_xtask_guards_that_scan_packages(self) -> None:
        guards = "cargo test --locked -p xtask --bin xtask -- repo_rules boundary"
        self.assertIn(guards, job_block(repo_text(".github/workflows/ci.yml"), "frontend"))
        commands = runpy.run_path(str(REPO / "scripts/check-changed.py"))["commands"]
        cmds = [cmd for _, cmd in commands(["packages/hya-tui/src/app.tsx"])]
        self.assertTrue(any("repo_rules boundary" in cmd for cmd in cmds), cmds)

    def test_bus_changes_build_app_peers_before_testing(self) -> None:
        commands = runpy.run_path(str(REPO / "scripts/check-changed.py"))["commands"]
        ci = repo_text(".github/workflows/ci.yml")
        for path in (
            "crates/hya-bus/src/lib.rs",
            "crates/hya-bundle-sdk/src/bus/binary.rs",
            "crates/hya-runtime-catalog/src/hya_bus.rs",
            "crates/hya-runtime-catalog/src/runtime_registry/directory.rs",
            "crates/hya-engine/src/engine/engine/hya_bus.rs",
            "crates/hya-app/tests/fixtures/bus/roundtrip.rs",
            "crates/hya-abi-v3-conformance/tests/fixtures/bus/client.rs",
            "tests/fixtures/bus_contract.rs",
            "crates/hya-native-v3-host/src/tool_loader/v3/bus.rs",
            "proto/hya/native/v3/handshake.proto",
        ):
            with self.subTest(path=path):
                cmds = [cmd for _, cmd in commands([path])]
                build = next(cmd for cmd in cmds if cmd.startswith("cargo build -p hya-app "))
                tests = next(cmd for cmd in cmds if "cargo test -p hya-app " in cmd)
                self.assertIn("-p hya-abi-v3-conformance", build)
                self.assertLess(cmds.index(build), cmds.index(tests))
                for peer in ("test_v3_host_peer", "test_v3_provider_peer", "test_bus_client", "test_bus_a", "test_bus_b"):
                    self.assertIn(f"--example {peer}", build)
                    self.assertIn(f"--example {peer}", ci)

    def test_local_checks_cover_embedded_build_and_test_inputs(self) -> None:
        commands = runpy.run_path(str(REPO / "scripts/check-changed.py"))["commands"]
        cases = {
            "crates/removed-package/Cargo.toml": set(),
            "crates/removed-package/src/lib.rs": set(),
            "crates/hya-store/migrations/0008_perf_event_log_indexes.sql": {"hya-store"},
            "crates/hya-bundle-registry/bundle_migrations/0005_listing_cache.sql": {"hya-bundle-registry"},
            "crates/hya-providers/src/provider/registry.json": {"hya-providers"},
            "crates/hya-code-mode/src/code_mode/bridge.js": {"hya-code-mode"},
            "crates/hya-tool-runtime/src/tool/host_runtime/ports.rs": {
                "hya-tool-runtime", "hya-engine", "hya-native-v3-host", "hya-app", "hya-backend", "hya-runtime-catalog",
            },
            "crates/hya-native-v3-transport/src/conduit.rs": {
                "hya-native-v3-transport", "hya-native-v3-host", "hya-abi-v3-conformance",
            },
            "crates/hya-native-v3-host/src/tool_loader/v3/handshake.rs": {
                "hya-native-v3-host", "hya-app", "hya-backend",
            },
            "crates/hya-abi-v3-conformance/src/conformance.rs": {
                "hya-abi-v3-conformance", "hya-backend",
            },
            "crates/hya-native-v3-host/tests/fixtures/v3_rpc.c": {"hya-native-v3-host"},
            "crates/hya-domain/src/domain/event.rs": {"hya-domain", "hya-native-v3-wire", "xtask"},
            "crates/hya-native-v3-wire/src/codec/values/views.rs": {
                "hya-native-v3-wire", "hya-native-v3-host", "hya-abi-v3-conformance",
                "hya-native-v3-transport",
            },
            "crates/hya-native-v3-wire/src/codec.rs": {
                "hya-native-v3-wire", "hya-native-v3-host", "hya-abi-v3-conformance",
                "hya-native-v3-transport",
            },
            "public/schema/v3/config.json": {"hya-app", "hya-backend"},
            "scripts/hya-install.sh": {"hya-backend", "xtask"},
            "versions.toml": {"hya-version", "xtask"},
            "crates/hya-native-v3-wire/include/hya_bundle.h": {
                "hya-native-v3-wire", "hya-native-v3-host", "hya-abi-v3-conformance",
                "hya-native-v3-transport", "xtask",
            },
            "tests/fixtures/bundle_source.rs": {"hya-backend", "hya-bundle-package"},
            "tests/fixtures/counting_allocator.rs": {"hya-builtins", "hya-store"},
            "tests/fixtures/hook-wire.json": {"hya-backend"},
            "tests/fixtures/event_script.rs": {"hya-backend", "hya-native-v3-wire"},
            "tests/fixtures/stand_ins.rs": {"hya-backend", "hya-engine", "hya-runtime-catalog"},
            "crates/hya-protojson/src/lib.rs": {"hya-api", "hya-native-v3-wire", "hya-protojson"},
            "crates/hya-proto-build/src/dispatch.rs": {"hya-proto-build", "hya-native-v3-wire", "xtask"},
            "tests/fixtures/sigstore.rs": {"hya-bundle-registry", "hya-backend"},
            "tests/fixtures/offline_catalogs.rs": {"hya-app", "hya-backend", "hya-server"},
            "tests/fixtures/native_package.rs": {"hya-bundle-registry", "hya-backend", "hya-bundle-package"},
            "tests/fixtures/tool_schema.rs": {
                "hya-app", "hya-backend", "hya-engine", "hya-native-v3-host", "hya-runtime-catalog",
            },
            "tests/fixtures/catalogs.rs": {"hya-backend", "hya-engine", "hya-runtime-catalog", "hya-store"},
            "tests/fixtures/memory_journal.rs": {"hya-app", "hya-engine", "hya-server"},
            "tests/fixtures/memory_application.rs": {"hya-app", "hya-server"},
            "tests/fixtures/engine.rs": {"hya-app", "hya-backend", "hya-engine", "hya-native-v3-host"},
            "tests/fixtures/engine_session.rs": {"hya-app", "hya-backend", "hya-engine", "hya-native-v3-host"},
            "tests/fixtures/engine_agents.rs": {"hya-app", "hya-backend", "hya-engine", "hya-native-v3-host"},
            "tests/fixtures/events.rs": {"hya-backend", "hya-engine", "hya-native-v3-wire", "hya-store"},
            "tests/fixtures/store.rs": {"hya-backend", "hya-store"},
            "tests/fixtures/provider_test_support.rs": {"hya-app", "hya-backend"},
            "tests/fixtures/fake_provider.rs": {"hya-app", "hya-backend", "hya-engine"},
        }
        for path, expected in cases.items():
            with self.subTest(path=path):
                cmds = [cmd for _, cmd in commands([path]) if cmd.startswith("cargo fmt")]
                self.assertCountEqual([cmd.split()[3] for cmd in cmds], expected)
        bun, claude = "crates/hya-plugin-bun/adapter", "crates/hya-plugin-claude/adapter"
        for name in ("wire.gen", "protocol", "stdio"):
            changed = commands([f"packages/hya-plugin-protocol/src/{name}.ts"])
            self.assertEqual([d for d, _ in changed if d != "."], [bun, claude])
            self.assertTrue(any("cargo test -p xtask --all-features" in cmd for _, cmd in changed))
            self.assertIn((".", "bash tests/install_script.sh"), changed)
            self.assertEqual([d for d, _ in commands([f"{bun}/src/{name}.ts"]) if d != "."], [bun])
        for path in ("install.sh", "tests/install_script.sh", f"{bun}/src/index.ts", f"{claude}/src/main.ts"):
            cmds = commands([path])
            self.assertIn((".", "bash tests/install_script.sh"), cmds)
            self.assertFalse(any("test -p hya-backend" in cmd for _, cmd in cmds))
            self.assertNotIn((".", "bash tests/install_script.sh"),
                             commands([path, "crates/hya-backend/src/main.rs"]))
        self.assertEqual([d for d, _ in commands([f"{bun}/src/index.ts"]) if d != "."], [bun])
        for package in ("hya-app", "hya-server"):
            cmds = [cmd for _, cmd in commands([f"crates/{package}/src/lib.rs"])]
            self.assertTrue(any(f"cargo test -p {package} --no-default-features" in cmd for cmd in cmds))
        app = [cmd for _, cmd in commands(["crates/hya-app/src/app/native_v3_tests.rs"])]
        self.assertTrue(any("cargo test -p hya-app --no-default-features --features native-v3" in cmd
                            for cmd in app))
        self.assertTrue(any("cargo test -p hya-bundle-catalog --all-features" in cmd
                            for _, cmd in commands(["crates/hya-bundle-catalog/src/bundle/tool_descriptor.rs"])))
        codec = "crates/hya-native-v3-wire/src/codec.rs"
        self.assertTrue(any("hya-native-v3-wire --features bundle-runtime --test it" in cmd
                            for _, cmd in commands([codec])))
        header = "crates/hya-native-v3-wire/include/hya_bundle.h"
        for path in (header, "crates/xtask/src/native_policy.rs", "crates/xtask/src/gen_native.rs",
                     "crates/xtask/src/abi_v3/mod.rs", "crates/hya-native-v3-wire/src/lifecycle.json"):
            with self.subTest(path=path):
                cmds = commands([path])
                for task in ("check-native", "check-abi-v3"):
                    self.assertIn((".", f"cargo run -p xtask -- {task}"), cmds)
        page = "docs/reference/config.md"
        self.assertTrue(any("documented_samples_parse_and_validate" in cmd for _, cmd in commands([page])))
        self.assertFalse(any("documented_samples_parse_and_validate" in cmd
                             for _, cmd in commands([page, "public/schema/v3/config.json"])))
        self.assertEqual(commands(["public/index.html", "docs/site/astro.config.mjs"]), [])
        self.assertEqual(commands(["versions.toml", "versions.toml"]), commands(["versions.toml"]))

    def test_generated_code_drift_check_covers_relay(self) -> None:
        build = job_block(repo_text(".github/workflows/ci.yml"), "build-bin")
        drift = re.search(r'(?s)"\$\{RUNNER_TEMP\}/ci-bins/xtask" gen-api\n(.*?)git diff HEAD --exit-code', build)
        self.assertIsNotNone(drift)
        self.assertIn('"${RUNNER_TEMP}/ci-bins/xtask" gen-relay\n', drift.group(1))

    def test_workflow_cargo_packages_exist_in_the_workspace(self) -> None:
        workspace = tomllib.loads(repo_text("Cargo.toml"))["workspace"]
        manifests = [m for pattern in workspace["members"] for m in REPO.glob(f"{pattern}/Cargo.toml")]
        packages = {tomllib.loads(m.read_text(encoding="utf-8"))["package"]["name"] for m in manifests}
        for path in REPO.glob(".github/workflows/*.yml"):
            for line in path.read_text(encoding="utf-8").replace("\\\n", " ").splitlines():
                if "cargo " in line:
                    for package in re.findall(r"\s-p\s+([\w-]+)", line):
                        self.assertIn(package, packages, f"{path.name}: {line.strip()}")


class ReleaseCiTests(unittest.TestCase):
    """Fast in-process unit tests for release.yml Step 1 gate and release_ci.py."""

    _tmp: tempfile.TemporaryDirectory[str]
    ca_pem: pathlib.Path
    leaf_key: pathlib.Path
    leaf_der: bytes
    gate_code: Any
    script_sha256: str

    @classmethod
    def setUpClass(cls) -> None:
        cls._tmp = tempfile.TemporaryDirectory()
        d = pathlib.Path(cls._tmp.name)
        ca_key, cls.ca_pem = d / "ca.key", d / "ca.pem"
        cls.leaf_key, csr, der, ext = d / "leaf.key", d / "leaf.csr", d / "leaf.der", d / "ext.cnf"
        for cmd in (
            ["openssl", "ecparam", "-name", "prime256v1", "-genkey", "-noout", "-out", str(ca_key)],
            ["openssl", "req", "-x509", "-new", "-key", str(ca_key), "-subj", "/O=test/CN=ca", "-days", "2", "-out", str(cls.ca_pem)],
            ["openssl", "ecparam", "-name", "prime256v1", "-genkey", "-noout", "-out", str(cls.leaf_key)],
            ["openssl", "req", "-new", "-key", str(cls.leaf_key), "-subj", "/CN=leaf", "-out", str(csr)],
        ):
            subprocess.run(cmd, check=True, capture_output=True)
        ext.write_text(
            "\n".join(
                [
                    "basicConstraints = CA:FALSE",
                    "keyUsage = critical, digitalSignature",
                    "extendedKeyUsage = codeSigning",
                    "1.3.6.1.4.1.57264.1.8 = ASN1:UTF8String:https://token.actions.githubusercontent.com",
                    "1.3.6.1.4.1.57264.1.9 = ASN1:UTF8String:https://github.com/chrono-foundry/hya/.github/workflows/release.yml@refs/tags/v0.64.0",
                    "1.3.6.1.4.1.57264.1.11 = ASN1:UTF8String:github-hosted",
                    "1.3.6.1.4.1.57264.1.12 = ASN1:UTF8String:https://github.com/chrono-foundry/hya",
                    f"1.3.6.1.4.1.57264.1.13 = ASN1:UTF8String:{'a' * 40}",
                    "1.3.6.1.4.1.57264.1.14 = ASN1:UTF8String:refs/tags/v0.64.0",
                    "1.3.6.1.4.1.57264.1.17 = ASN1:UTF8String:338064108",
                ]
            )
            + "\n",
            encoding="utf-8",
        )
        subprocess.run(
            ["openssl", "x509", "-req", "-in", str(csr), "-CA", str(cls.ca_pem), "-CAkey", str(ca_key),
             "-CAcreateserial", "-days", "1", "-extfile", str(ext), "-outform", "DER", "-out", str(der)],
            check=True,
            capture_output=True,
        )
        cls.leaf_der = der.read_bytes()

        release_yml = repo_text(".github/workflows/release.yml")
        fast_block = job_block(release_yml, "fast-release")
        m = re.search(r"python3 - <<'PY'\n(.*?)\n[ \t]+PY\b", fast_block, re.S)
        assert m is not None, "could not locate Step 1 inline gate in release.yml"
        cls.gate_code = compile(textwrap.dedent(m.group(1)), "release.yml:gate", "exec")
        cls.script_sha256 = release_ci.sha256_file(release_ci.__file__)

    @classmethod
    def tearDownClass(cls) -> None:
        cls._tmp.cleanup()

    @classmethod
    def _sign_bundle(cls, blob: bytes) -> bytes:
        with tempfile.NamedTemporaryFile(delete=False) as tf:
            tf.write(blob)
            p = tf.name
        try:
            sig = subprocess.check_output(["openssl", "dgst", "-sha256", "-sign", str(cls.leaf_key), p])
        finally:
            os.unlink(p)
        bundle = {
            "mediaType": "application/vnd.dev.sigstore.bundle.v0.3+json",
            "verificationMaterial": {
                "certificate": {"rawBytes": base64.b64encode(cls.leaf_der).decode("ascii")},
                "tlogEntries": [{"logIndex": "42", "inclusionProof": {"logIndex": "42", "treeSize": "43"}}],
            },
            "messageSignature": {
                "messageDigest": {"algorithm": "SHA2_256", "digest": base64.b64encode(hashlib.sha256(blob).digest()).decode("ascii")},
                "signature": base64.b64encode(sig).decode("ascii"),
            },
        }
        return (json.dumps(bundle) + "\n").encode("utf-8")

    @staticmethod
    def _make_standalone_manifest(target: str, abi_version: str = "3.2.0", **overrides: Any) -> bytes:
        doc: dict[str, Any] = {
            "target": target,
            "abi_major": 3,
            "abi_semver": abi_version,
            "interfaces": {"hya.native.v3.host.SessionStore": 1},
            "revisions": {"hya.native.v3.host.SessionStore": 2},
            "interface_table": [{"name": "hya.native.v3.host.SessionStore", "id": 1, "revision": 2, "status": "active", "methods": []}],
        }
        doc.update(overrides)
        return (json.dumps(doc) + "\n").encode("utf-8")

    def _make_donor_zips(
        self,
        *,
        version: str,
        abi_version: str,
        tree_sha: str,
        wf_sha256: str,
        script_sha256: str,
        event_name: str,
        pr_base_sha: str = "",
    ) -> dict[str, bytes]:
        zips: dict[str, bytes] = {}
        for t in release_ci.TARGETS:
            arch_name = f"hya-{version}-{t}.tar.xz"
            kit_name = f"hya-abi-v3-kit-{abi_version}-{t}.tar.gz"
            man_name = f"abi-manifest-{t}.json"
            arch_b = f"arch-{version}-{t}".encode()
            kit_b = f"kit-{abi_version}-{t}".encode()
            man_b = self._make_standalone_manifest(t, abi_version)
            sha_txt = f"{hashlib.sha256(arch_b).hexdigest()}  ./{arch_name}\n{hashlib.sha256(kit_b).hexdigest()}  ./{kit_name}\n"
            abi_txt = (
                f"{hashlib.sha256(kit_b).hexdigest()}  ./{kit_name}\n"
                f"{hashlib.sha256(man_b).hexdigest()}  ./{man_name}\n"
            )
            prov = {
                "target": t,
                "source_tree_sha": tree_sha,
                "release_workflow_sha256": wf_sha256,
                "release_script_sha256": script_sha256,
                "event_name": event_name,
                "pr_base_sha": pr_base_sha,
            }
            buf = io.BytesIO()
            with zipfile.ZipFile(buf, "w") as zf:
                zf.writestr(arch_name, arch_b)
                zf.writestr(kit_name, kit_b)
                zf.writestr(man_name, man_b)
                zf.writestr(f"release-manifest-{t}.json", json.dumps({
                    "schema_version": 1,
                    "version": version,
                    "tag": f"v{version}",
                    "targets": {t: {
                        "archive": arch_name,
                        "sha256": hashlib.sha256(arch_b).hexdigest(),
                        "size_bytes": len(arch_b),
                    }},
                }))
                zf.writestr(f"SHA256SUMS-{t}", sha_txt)
                zf.writestr(f"ABI-SDK-SHA256SUMS-{t}", abi_txt)
                zf.writestr(f"build-provenance-{t}.json", json.dumps(prov))
            zips[f"release-assets-{t}"] = buf.getvalue()
        return zips

    def _run_inline_gate(self, routes: dict[str, Any], *, tag: str = "v0.64.0", sha: str = "a" * 40) -> tuple[int, str, list[str], dict[str, str], dict[str, str]]:
        seen_urls: list[str] = []

        class _FakeResp:
            def __init__(self, payload: bytes) -> None:
                self._payload = payload

            def read(self) -> bytes:
                return self._payload

            def __enter__(self) -> _FakeResp:
                return self

            def __exit__(self, *args: Any) -> None:
                return None

        def fake_urlopen(req: Any, timeout: int = 30) -> _FakeResp:
            url = req.full_url if hasattr(req, "full_url") else str(req)
            path = url.split("/repos/chrono-foundry/hya/", 1)[1]
            seen_urls.append(path)
            if path not in routes:
                raise urllib.error.HTTPError(url, 404, "Not Found", {}, io.BytesIO(b"not found"))
            return _FakeResp(json.dumps(routes[path]).encode("utf-8"))

        with tempfile.TemporaryDirectory() as tmp:
            gh_env = pathlib.Path(tmp) / "env"
            gh_out = pathlib.Path(tmp) / "out"
            gh_env.write_text("", encoding="utf-8")
            gh_out.write_text("", encoding="utf-8")
            env = {
                "GITHUB_REF_NAME": tag,
                "GITHUB_REPOSITORY": "chrono-foundry/hya",
                "GITHUB_SHA": sha,
                "GITHUB_API_URL": "https://api.mock.test",
                "GITHUB_SERVER_URL": "https://github.com",
                "GH_TOKEN": "tok",
                "GITHUB_ENV": str(gh_env),
                "GITHUB_OUTPUT": str(gh_out),
            }
            out_buf = io.StringIO()
            rc, msg = 0, ""
            with (
                mock.patch.dict(os.environ, env, clear=False),
                mock.patch("urllib.request.urlopen", side_effect=fake_urlopen),
                mock.patch.object(sys, "stdout", out_buf),
            ):
                try:
                    exec(self.gate_code, {"__name__": "__main__"})
                except SystemExit as exc:
                    rc = exc.code if isinstance(exc.code, int) else 1
                    msg = str(exc)
            env_kv = dict(line.split("=", 1) for line in gh_env.read_text().splitlines() if "=" in line)
            out_kv = dict(line.split("=", 1) for line in gh_out.read_text().splitlines() if "=" in line)
            return rc, msg or out_buf.getvalue(), seen_urls, env_kv, out_kv

    def test_inline_step1_gate_push_fast_path_and_dispatch_fallback(self) -> None:
        sha = "a" * 40
        base_routes = {
            f"compare/{sha}...main?per_page=1": {"status": "identical"},
            f"actions/workflows/ci.yml/runs?head_sha={sha}&event=push&status=completed&per_page=100&page=1": {
                "workflow_runs": [
                    {
                        "id": 1001,
                        "event": "push",
                        "status": "completed",
                        "conclusion": "success",
                        "head_sha": sha,
                        "head_repository": {"full_name": "chrono-foundry/hya"},
                        "updated_at": "2026-12-11T10:00:00Z",
                        "run_attempt": 1,
                    }
                ]
            },
            f"actions/workflows/ci.yml/runs?head_sha={sha}&event=workflow_dispatch&status=completed&per_page=100&page=1": {
                "workflow_runs": []
            },
            f"commits/{sha}/check-runs?check_name=ci-gate&status=completed&per_page=100&page=1": {
                "check_runs": [
                    {
                        "name": "ci-gate",
                        "app": {"slug": "github-actions"},
                        "status": "completed",
                        "conclusion": "success",
                        "details_url": "https://github.com/chrono-foundry/hya/actions/runs/1001/job/555",
                    }
                ]
            },
        }
        # 1. Green push fast path: 0 `/jobs` calls, exports VERSION + version!
        rc, msg, urls, env_kv, out_kv = self._run_inline_gate(base_routes)
        self.assertEqual(rc, 0, msg)
        self.assertEqual(env_kv["VERSION"], "0.64.0")
        self.assertEqual(out_kv["version"], "0.64.0")
        self.assertFalse(any("/jobs" in u for u in urls), f"push fast-path must make 0 /jobs calls: {urls}")

        # 2. Non-main commit rejected.
        rc, msg, *_ = self._run_inline_gate({**base_routes, f"compare/{sha}...main?per_page=1": {"status": "diverged"}})
        self.assertNotEqual(rc, 0)
        self.assertIn("not on main", msg)

        # 3. Partial workflow_dispatch (scope=docs) rejected when push failed; full scope=all accepted!
        disp_base = {
            **base_routes,
            f"actions/workflows/ci.yml/runs?head_sha={sha}&event=push&status=completed&per_page=100&page=1": {
                "workflow_runs": [{**base_routes[f"actions/workflows/ci.yml/runs?head_sha={sha}&event=push&status=completed&per_page=100&page=1"]["workflow_runs"][0], "conclusion": "failure"}]
            },
            f"actions/workflows/ci.yml/runs?head_sha={sha}&event=workflow_dispatch&status=completed&per_page=100&page=1": {
                "workflow_runs": [
                    {
                        "id": 2002,
                        "event": "workflow_dispatch",
                        "status": "completed",
                        "conclusion": "success",
                        "head_sha": sha,
                        "head_repository": {"full_name": "chrono-foundry/hya"},
                        "updated_at": "2026-12-11T10:10:00Z",
                        "run_attempt": 1,
                    }
                ]
            },
            f"commits/{sha}/check-runs?check_name=ci-gate&status=completed&per_page=100&page=1": {
                "check_runs": [
                    {
                        "name": "ci-gate",
                        "app": {"slug": "github-actions"},
                        "status": "completed",
                        "conclusion": "success",
                        "details_url": "https://github.com/chrono-foundry/hya/actions/runs/2002/job/777",
                    }
                ]
            },
        }
        partial_jobs = {"jobs": [{"name": "changes", "conclusion": "success"}, {"name": "docs", "conclusion": "success"}, {"name": "ci-gate", "conclusion": "success"}]}
        rc, _, _, _, _ = self._run_inline_gate({**disp_base, "actions/runs/2002/jobs?per_page=100&page=1": partial_jobs})
        self.assertNotEqual(rc, 0, "partial workflow_dispatch must be rejected")

        full_jobs = {"jobs": [{"name": n, "conclusion": "success"} for n in ("changes", "darwin-lint", "build-bin", "frontend", "docs", "ci-gate")] + [{"name": "tui", "conclusion": "skipped"}]}
        rc, msg, urls, _, _ = self._run_inline_gate({**disp_base, "actions/runs/2002/jobs?per_page=100&page=1": full_jobs})
        self.assertEqual(rc, 0, msg)
        self.assertTrue(any("actions/runs/2002/jobs" in u for u in urls))

    def test_deterministic_tar_across_order_and_mtimes(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            t = pathlib.Path(tmp)
            tars: list[bytes] = []
            for idx, order in enumerate((("b.txt", "a.txt", "nested/z.bin"), ("nested/z.bin", "a.txt", "b.txt"))):
                root = t / f"run-{idx}"
                pkg = root / "hya-0.64.0-x86_64-unknown-linux-gnu"
                (pkg / "bin").mkdir(parents=True)
                (pkg / "nested").mkdir(parents=True)
                for rel in order:
                    (pkg / rel).write_bytes(f"payload-{rel}".encode("utf-8"))
                exe = pkg / "bin/hya"
                exe.write_bytes(b"#!/bin/sh\necho hya\n")
                os.chmod(exe, 0o755)
                os.symlink("hya", pkg / "bin/hya-link")
                ts = 1700000000 + idx * 86400
                for item in pkg.rglob("*"):
                    if not item.is_symlink():
                        os.utime(item, (ts, ts))
                buf = io.BytesIO()
                release_ci.write_deterministic_tar(str(root), "hya-0.64.0-x86_64-unknown-linux-gnu", buf)
                tars.append(buf.getvalue())

            self.assertEqual(hashlib.sha256(tars[0]).hexdigest(), hashlib.sha256(tars[1]).hexdigest())
            with tarfile.open(fileobj=io.BytesIO(tars[0]), mode="r:") as tf:
                by_name = {m.name: m for m in tf.getmembers()}
                self.assertEqual(tf.extractfile(by_name["hya-0.64.0-x86_64-unknown-linux-gnu/a.txt"]).read(), b"payload-a.txt")
                self.assertTrue(by_name["hya-0.64.0-x86_64-unknown-linux-gnu/bin/hya"].mode & 0o111)
                self.assertEqual(by_name["hya-0.64.0-x86_64-unknown-linux-gnu/bin/hya-link"].linkname, "hya")

    def test_verify_target_abi_manifests(self) -> None:
        target = "x86_64-unknown-linux-gnu"
        ok, reason = release_ci.verify_target_abi_manifests(
            target=target,
            standalone_bytes=self._make_standalone_manifest(target),
            abi_version="3.2.0",
        )
        self.assertTrue(ok, reason)

        # Catches transposed target, leaked hya_version, bool/wrong abi_major, and malformed tables.
        for bad_standalone, desc in (
            (self._make_standalone_manifest("aarch64-apple-darwin"), "transposed standalone target"),
            (self._make_standalone_manifest(target, hya_version="0.64.0"), "leaked hya_version"),
            (self._make_standalone_manifest(target, abi_major=True), "bool abi_major"),
            (self._make_standalone_manifest(target, abi_semver="3.1.0"), "wrong abi_semver"),
            (self._make_standalone_manifest(target, interfaces={}), "empty interfaces"),
            (self._make_standalone_manifest(target, revisions={}), "empty revisions"),
            (self._make_standalone_manifest(target, interface_table=[]), "empty interface_table"),
        ):
            with self.subTest(desc=desc):
                ok, _ = release_ci.verify_target_abi_manifests(
                    target=target, standalone_bytes=bad_standalone, abi_version="3.2.0"
                )
                self.assertFalse(ok, desc)

    def test_sigstore_bundle_crypto_verification(self) -> None:
        real_bundle = (REPO / "crates/hya-backend/tests/fixtures/release-v0.61.1-abi-sdk.sigstore.json").read_bytes()
        real_digest = "5a5da68b54e93bcbeebc023858a25f41740bc95a03ea387d64a542cfc32fc41c"
        real_sha = "84e802b11e86e394c58d843a478026b7963771e2"
        ok, reason = release_ci.verify_sigstore_bundle(
            real_bundle, repo="chrono-foundry/hya", tag="v0.61.1", expected_sha=real_sha.upper(),
            expected_digest_hex=real_digest, use_cosign=False,
        )
        self.assertTrue(ok, reason)
        for kwargs, desc in (
            ({"tag": "v0.61.0", "expected_sha": real_sha, "expected_digest_hex": real_digest}, "wrong tag"),
            ({"tag": "v0.61.1", "expected_sha": "0" * 40, "expected_digest_hex": real_digest}, "wrong sha (.1.13)"),
            ({"tag": "v0.61.1", "expected_sha": real_sha, "expected_digest_hex": "0" * 64}, "wrong digest"),
            ({"tag": "v0.61.1", "expected_sha": real_sha, "expected_digest_hex": real_digest, "expected_owner_id": "999"}, "wrong owner (.1.17)"),
        ):
            ok, _ = release_ci.verify_sigstore_bundle(real_bundle, repo="chrono-foundry/hya", use_cosign=False, **kwargs)
            self.assertFalse(ok, desc)

        blob = b"synthetic-release-blob"
        syn_bundle = self._sign_bundle(blob)
        ok, reason = release_ci.verify_sigstore_bundle(
            syn_bundle, repo="chrono-foundry/hya", tag="v0.64.0", expected_sha="a" * 40,
            blob_bytes=blob, ca_bundle_path=str(self.ca_pem), use_cosign=False,
        )
        self.assertTrue(ok, reason)
        ok, _ = release_ci.verify_sigstore_bundle(
            syn_bundle, repo="chrono-foundry/hya", tag="v0.64.0", expected_sha="a" * 40,
            blob_bytes=b"tampered", ca_bundle_path=str(self.ca_pem), use_cosign=False,
        )
        self.assertFalse(ok, "tampered blob must be rejected")

    def test_cmd_validate_uses_local_script_hash_and_checks_alignment(self) -> None:
        sha, tree = "a" * 40, "b" * 40
        wf_bytes = b"name: release\n"
        routes = {
            f"commits/{sha}": {"commit": {"tree": {"sha": tree}}},
            f"contents/versions.toml?ref={sha}": 'version = "0.64.0"\nabi_version = "3.2.0"\nminimum_backend_version = "0.60.0"\n',
            f"contents/Cargo.toml?ref={sha}": '[workspace.package]\nversion = "0.64.0"\n',
            f"contents/crates/hya-backend/Cargo.toml?ref={sha}": "[package]\nversion.workspace = true\n",
            f"contents/packages/hya-tui/frontend-version.ts?ref={sha}": 'export const frontendVersion = "0.64.0";\nexport const minimumBackendVersion = "0.60.0";\n',
            f"contents/CHANGELOG.md?ref={sha}": "# 0.64.0\n\n- Changes.\n",
            f"contents/.github/workflows/release.yml?ref={sha}": wf_bytes,
        }
        client = MockGitHubClient(routes=routes)
        with tempfile.TemporaryDirectory() as tmp:
            orig = os.getcwd()
            os.chdir(tmp)
            try:
                gh_env = pathlib.Path(tmp) / "gh.env"
                gh_env.write_text("", encoding="utf-8")
                env = {"GITHUB_REF_NAME": "v0.64.0", "GITHUB_SHA": sha, "GITHUB_ENV": str(gh_env)}
                with mock.patch.dict(os.environ, env, clear=False), mock.patch.object(release_ci, "client_from_env", return_value=client):
                    self.assertEqual(release_ci.main(["validate"]), 0)
                kv = dict(line.split("=", 1) for line in gh_env.read_text().splitlines() if "=" in line)
                self.assertEqual(kv["VERSION"], "0.64.0")
                self.assertEqual(kv["ABI_VERSION"], "3.2.0")
                self.assertNotIn("SDK_VERSION", kv)
                self.assertEqual(kv["TAG_TREE_SHA"], tree)
                self.assertEqual(kv["TAG_WORKFLOW_SHA256"], hashlib.sha256(wf_bytes).hexdigest())
                self.assertEqual(kv["TAG_SCRIPT_SHA256"], self.script_sha256)
                self.assertIn("--version 0.64.0", pathlib.Path("RELEASE_NOTES.md").read_text())
                # Confirm cmd_validate makes 0 release_ci.py downloads and 0 ci-gate calls!
                self.assertFalse(any("release_ci.py" in g or "ci.yml" in g or "check-runs" in g for g in client.gets))
                # Host validation is decoupled from the SDK crate version.
                self.assertFalse(any("hya-bundle-sdk" in g for g in client.gets))
            finally:
                os.chdir(orig)

        # cmd_plan: chooses `prebuild` when no donor exists, `skip` when merged-PR donor exists, `warm-cache` on Cargo.lock push.
        def run_plan(plan_routes: dict[str, Any], *, event_name: str = "push", push_before: str = "") -> dict[str, str]:
            c = MockGitHubClient(routes=plan_routes)
            with tempfile.TemporaryDirectory() as tmp:
                gh_out = pathlib.Path(tmp) / "plan.out"
                gh_out.write_text("", encoding="utf-8")
                env = {"CHECK_SHA": sha, "EVENT_NAME": event_name, "PUSH_BEFORE": push_before, "GITHUB_RUN_ID": "99999", "GITHUB_OUTPUT": str(gh_out)}
                with mock.patch.dict(os.environ, env, clear=False), mock.patch.object(release_ci, "client_from_env", return_value=c):
                    self.assertEqual(release_ci.main(["plan"]), 0)
                return dict(line.split("=", 1) for line in gh_out.read_text().splitlines() if "=" in line)

        plan_base = {
            **routes,
            "git/ref/tags/v0.64.0": None,
            f"actions/workflows/release.yml/runs?head_sha={sha}&status=completed&per_page=100": {"workflow_runs": []},
            "actions/workflows/release.yml/runs?status=completed&per_page=100&page=1": {"workflow_runs": []},
        }
        self.assertEqual(run_plan(plan_base), {"mode": "prebuild", "version": "0.64.0"})

        tagged_base = {
            **plan_base,
            "git/ref/tags/v0.64.0": {"ref": "refs/tags/v0.64.0", "object": {"type": "commit", "sha": sha}},
            f"compare/{'0'*39}1...{sha}": {"files": [{"filename": "Cargo.lock"}]},
        }
        self.assertEqual(run_plan(tagged_base, push_before="0" * 39 + "1")["mode"], "warm-cache")
        self.assertEqual(
            run_plan({**tagged_base, f"compare/{'0'*39}1...{sha}": {"files": [{"filename": "README.md"}]}}, push_before="0" * 39 + "1")["mode"],
            "skip",
        )

    def test_donor_acquire_merged_pr_batch_lookup_and_fallbacks(self) -> None:
        tag_sha, pr_head, pr_base_built, pr_base_live = "1" * 40, "2" * 40, "3" * 40, "4" * 40
        tree_sha = "t" * 40
        wf_bytes = b"name: release\n"
        wf_sha256 = hashlib.sha256(wf_bytes).hexdigest()
        zips = self._make_donor_zips(
            version="0.64.0", abi_version="3.2.0",
            tree_sha=tree_sha, wf_sha256=wf_sha256, script_sha256=self.script_sha256,
            event_name="pull_request", pr_base_sha=pr_base_built,
        )

        # Build 90 completed runs; run #2 (index 1) is the merged PR (pull_requests: [])!
        runs_90 = []
        routes: dict[str, Any] = {
            f"actions/workflows/release.yml/runs?head_sha={tag_sha}&status=completed&per_page=100": {"workflow_runs": []},
            f"commits/{pr_head}": {"commit": {"tree": {"sha": tree_sha}}},
            f"commits/{pr_head}/pulls": [
                {
                    "number": 407,
                    "state": "closed",
                    "merged_at": "2026-12-11T08:40:24Z",
                    "head": {"sha": pr_head},
                    "base": {"ref": "main", "sha": pr_base_live, "repo": {"full_name": "chrono-foundry/hya"}},
                }
            ],
            f"compare/{pr_base_built}...main?per_page=1": {"status": "ahead"},
            f"contents/.github/workflows/release.yml?ref={pr_base_built}": wf_bytes,
            f"contents/.github/scripts/release_ci.py?ref={pr_base_built}": pathlib.Path(release_ci.__file__).read_bytes(),
        }
        for i in range(90):
            rid = 9000 - i
            if i == 1:
                run = {
                    "id": rid,
                    "event": "pull_request",
                    "status": "completed",
                    "conclusion": "success",
                    "head_branch": "release/v0.64.0",
                    "head_sha": pr_head,
                    "head_repository": {"full_name": "chrono-foundry/hya"},
                    "pull_requests": [],  # Real GitHub REST behavior once PR is merged!
                }
                routes[f"actions/runs/{rid}/artifacts?per_page=30"] = {
                    "artifacts": [
                        {"name": name, "archive_download_url": f"https://dl.mock/{rid}/{name}", "expired": False}
                        for name in release_ci.REQUIRED_ARTIFACTS
                    ]
                }
                for name, raw in zips.items():
                    routes[f"https://dl.mock/{rid}/{name}"] = raw
            else:
                run = {
                    "id": rid,
                    "event": "push",
                    "status": "completed",
                    "conclusion": "success",
                    "head_branch": "main",
                    "head_sha": f"{i:040x}",
                    "head_repository": {"full_name": "chrono-foundry/hya"},
                }
                routes[f"actions/runs/{rid}/artifacts?per_page=30"] = {"artifacts": []}
            runs_90.append(run)
        routes["actions/workflows/release.yml/runs?status=completed&per_page=100&page=1"] = {"workflow_runs": runs_90}

        # Direct unit check: is_allowed_donor_run accepts merged PR with empty pull_requests!
        self.assertTrue(release_ci.is_allowed_donor_run(runs_90[1], "chrono-foundry/hya", 99999))

        client = MockGitHubClient(routes=routes)
        with tempfile.TemporaryDirectory() as tmp:
            orig = os.getcwd()
            os.chdir(tmp)
            try:
                out_json = pathlib.Path(tmp) / "donor.json"
                gh_out = pathlib.Path(tmp) / "gh.out"
                gh_out.write_text("", encoding="utf-8")
                env = {
                    "GITHUB_SHA": tag_sha,
                    "GITHUB_RUN_ID": "99999",
                    "GITHUB_OUTPUT": str(gh_out),
                    "VERSION": "0.64.0",
                    "ABI_VERSION": "3.2.0",
                    "TAG_TREE_SHA": tree_sha,
                    "TAG_WORKFLOW_SHA256": wf_sha256,
                    "TAG_SCRIPT_SHA256": self.script_sha256,
                }
                with mock.patch.dict(os.environ, env, clear=False), mock.patch.object(release_ci, "client_from_env", return_value=client):
                    self.assertEqual(release_ci.main(["donor-acquire", str(out_json), "--max-wait-seconds", "0"]), 0)
                self.assertTrue(out_json.is_file())
                self.assertEqual(json.loads(out_json.read_text())["run_id"], 8999)
                # Confirm batched Phase 2 lookup stops immediately (<= 15 total REST calls, NOT >105!).
                self.assertLessEqual(len(client.gets), 15, f"expected <= 15 REST calls, got {len(client.gets)}: {client.gets}")
            finally:
                os.chdir(orig)

        # HTTP 410 expired artifact falls back cleanly (donor_ready=false, active_donor=false).
        err_routes = {
            **routes,
            f"https://dl.mock/8999/{release_ci.REQUIRED_ARTIFACTS[0]}": release_ci.GitHubAPIError("Gone", status_code=410),
            f"actions/workflows/release.yml/runs?head_sha={tag_sha}&per_page=30": {"workflow_runs": []},
            "actions/workflows/release.yml/runs?per_page=100": {"workflow_runs": []},
        }
        client_410 = MockGitHubClient(routes=err_routes)
        with tempfile.TemporaryDirectory() as tmp:
            orig = os.getcwd()
            os.chdir(tmp)
            try:
                out_json = pathlib.Path(tmp) / "donor.json"
                gh_out = pathlib.Path(tmp) / "gh.out"
                gh_out.write_text("", encoding="utf-8")
                env = {
                    "GITHUB_SHA": tag_sha,
                    "GITHUB_RUN_ID": "99999",
                    "GITHUB_OUTPUT": str(gh_out),
                    "VERSION": "0.64.0",
                    "ABI_VERSION": "3.2.0",
                    "TAG_TREE_SHA": tree_sha,
                    "TAG_WORKFLOW_SHA256": wf_sha256,
                    "TAG_SCRIPT_SHA256": self.script_sha256,
                }
                with mock.patch.dict(os.environ, env, clear=False), mock.patch.object(release_ci, "client_from_env", return_value=client_410):
                    self.assertEqual(release_ci.main(["donor-acquire", str(out_json), "--max-wait-seconds", "0"]), 0)
                self.assertFalse(out_json.exists())
                kv = dict(line.split("=", 1) for line in gh_out.read_text().splitlines() if "=" in line)
                self.assertEqual(kv, {"donor_ready": "false", "active_donor": "false"})
            finally:
                os.chdir(orig)

        # Merged PR targeting non-main branch OR mismatched pr_base_sha workflow MUST be rejected!
        for desc, bad_routes in (
            ("non-main merged PR", {**routes, f"commits/{pr_head}/pulls": [{"number": 408, "merged_at": "2026-12-11T08:40:24Z", "head": {"sha": pr_head}, "base": {"ref": "dev", "repo": {"full_name": "chrono-foundry/hya"}}}]}),
            ("mismatched pr_base_sha workflow", {**routes, f"contents/.github/workflows/release.yml?ref={pr_base_built}": b"tampered"}),
        ):
            c_bad = MockGitHubClient(
                routes={
                    **bad_routes,
                    f"actions/workflows/release.yml/runs?head_sha={tag_sha}&per_page=30": {"workflow_runs": []},
                    "actions/workflows/release.yml/runs?per_page=100": {"workflow_runs": []},
                }
            )
            with tempfile.TemporaryDirectory() as tmp:
                orig = os.getcwd()
                os.chdir(tmp)
                try:
                    out_json = pathlib.Path(tmp) / "donor.json"
                    env = {"GITHUB_SHA": tag_sha, "GITHUB_RUN_ID": "99999", "VERSION": "0.64.0", "ABI_VERSION": "3.2.0", "TAG_TREE_SHA": tree_sha, "TAG_WORKFLOW_SHA256": wf_sha256, "TAG_SCRIPT_SHA256": self.script_sha256}
                    with mock.patch.dict(os.environ, env, clear=False), mock.patch.object(release_ci, "client_from_env", return_value=c_bad):
                        self.assertEqual(release_ci.main(["donor-acquire", str(out_json), "--max-wait-seconds", "0"]), 0)
                    self.assertFalse(out_json.exists(), desc)
                finally:
                    os.chdir(orig)

        # Active in-flight matching producer run with --max-wait-seconds 0 emits active_donor=true!
        active_routes = {
            f"actions/workflows/release.yml/runs?head_sha={tag_sha}&status=completed&per_page=100": {"workflow_runs": []},
            "actions/workflows/release.yml/runs?status=completed&per_page=100&page=1": {"workflow_runs": []},
            f"actions/workflows/release.yml/runs?head_sha={tag_sha}&per_page=30": {
                "workflow_runs": [{"id": 7777, "event": "push", "status": "in_progress", "head_branch": "main", "head_sha": tag_sha, "head_repository": {"full_name": "chrono-foundry/hya"}}]
            },
            "actions/workflows/release.yml/runs?per_page=100": {"workflow_runs": []},
            "actions/runs/7777/jobs?per_page=100": {"jobs": [{"name": "build x86_64-unknown-linux-gnu", "status": "in_progress", "steps": [{"name": "Mode prebuild", "status": "completed", "conclusion": "success"}]}]},
        }
        c_act = MockGitHubClient(routes=active_routes)
        with tempfile.TemporaryDirectory() as tmp:
            orig = os.getcwd()
            os.chdir(tmp)
            try:
                out_json, gh_out = pathlib.Path(tmp) / "donor.json", pathlib.Path(tmp) / "gh.out"
                gh_out.write_text("", encoding="utf-8")
                env = {"GITHUB_SHA": tag_sha, "GITHUB_RUN_ID": "99999", "GITHUB_OUTPUT": str(gh_out), "VERSION": "0.64.0", "ABI_VERSION": "3.2.0", "TAG_TREE_SHA": tree_sha, "TAG_WORKFLOW_SHA256": wf_sha256, "TAG_SCRIPT_SHA256": self.script_sha256}
                with mock.patch.dict(os.environ, env, clear=False), mock.patch.object(release_ci, "client_from_env", return_value=c_act):
                    self.assertEqual(release_ci.main(["donor-acquire", str(out_json), "--max-wait-seconds", "0"]), 0)
                kv = dict(line.split("=", 1) for line in gh_out.read_text().splitlines() if "=" in line)
                self.assertEqual(kv, {"donor_ready": "false", "active_donor": "true"})
            finally:
                os.chdir(orig)

    def test_publish_fresh_atomic_noop_promotion_immutability_and_422_race(self) -> None:
        sha = "a" * 40
        version, abi_v = "0.64.0", "3.2.0"
        data_files, sig_pairs = release_ci.expected_asset_groups(version, abi_v)

        with tempfile.TemporaryDirectory() as tmp:
            t = pathlib.Path(tmp)
            dist = t / "dist"
            dist.mkdir()
            notes = t / "RELEASE_NOTES.md"
            notes.write_text("# 0.64.0\n\nNotes.\n", encoding="utf-8")

            artifacts = t / "artifacts"
            for name, payload in self._make_donor_zips(
                version=version, abi_version=abi_v, tree_sha=sha,
                wf_sha256="b" * 64, script_sha256=self.script_sha256, event_name="push",
            ).items():
                release_ci.safe_extract_zip(payload, str(artifacts / name))

            def assemble() -> None:
                release_ci.assemble_dist_from_artifacts(str(artifacts), str(dist), version, abi_v)

            target = release_ci.TARGETS[0]
            source = artifacts / f"release-assets-{target}" / f"release-manifest-{target}.json"
            original = source.read_bytes()
            invalid = json.loads(original)
            invalid["targets"][target]["sha256"] = "0" * 64
            source.write_text(json.dumps(invalid))
            with self.assertRaisesRegex(ValueError, "release-manifest"):
                assemble()
            source.write_bytes(original)
            assemble()
            self.assertCountEqual((p.name for p in dist.iterdir()), data_files)
            manifest = dist / "release-manifest.json"
            self.assertCountEqual(json.loads(manifest.read_bytes())["targets"], release_ci.TARGETS)
            checksums = (dist / "SHA256SUMS").read_text().splitlines()
            self.assertEqual(len(checksums), 7)
            self.assertIn(f"{release_ci.sha256_file(str(manifest))}  ./release-manifest.json", checksums)
            abi_checksums = (dist / "ABI-SDK-SHA256SUMS").read_text().splitlines()
            self.assertEqual(len(abi_checksums), 6)
            self.assertTrue(any("hya-abi-v3-kit-" in line for line in abi_checksums))
            self.assertTrue(any("abi-manifest-" in line for line in abi_checksums))
            self.assertFalse(any("hya-abi-v3-sdk-" in line for line in abi_checksums))
            self.assertFalse(any(p.name.startswith("hya-abi-v3-sdk-") for p in dist.iterdir()))

            # Exercise the actual signing target selection without contacting Sigstore.
            bundles = {name: self._sign_bundle((dist / name).read_bytes()) for _, name in sig_pairs}

            def sign(cmd: list[str], **kwargs: Any) -> Any:
                self.assertEqual(cmd[:2], ["cosign", "sign-blob"])
                pathlib.Path(cmd[-2]).write_bytes(bundles[pathlib.Path(cmd[-1]).name])
                return subprocess.CompletedProcess(cmd, 0)

            versions = {"VERSION": version, "ABI_VERSION": abi_v}
            with mock.patch.dict(os.environ, versions), mock.patch.object(subprocess, "run", side_effect=sign):
                self.assertEqual(release_ci.main(["sign", "--signing-config", "unused", "--dist-dir", str(dist)]), 0)
            self.assertEqual(len(list(dist.glob("*.sigstore.json"))), 5)

            # In-memory GitHub release store.
            store: dict[str, Any] = {
                "releases": {},
                "next_id": 100,
                "latest_id": None,
                "force_422_race": False,
                "tag_obj_sha": "f" * 40,
            }

            def make_asset_record(aid: int, name: str, raw: bytes) -> dict[str, Any]:
                return {
                    "id": aid,
                    "name": name,
                    "state": "uploaded",
                    "size": len(raw),
                    "digest": f"sha256:{hashlib.sha256(raw).hexdigest()}",
                    "url": f"https://api.mock.test/assets/{aid}",
                }

            def get_route(key: str, mode: str) -> Any:
                if key == "git/ref/tags/v0.64.0":
                    return {"ref": "refs/tags/v0.64.0", "object": {"type": "tag", "sha": store["tag_obj_sha"]}}
                if key == f"git/tags/{store['tag_obj_sha']}":
                    return {"object": {"type": "commit", "sha": sha}}
                if key == "releases/tags/v0.64.0":
                    for r in store["releases"].values():
                        if r["tag_name"] == "v0.64.0" and not r["draft"]:
                            return r
                    return None
                if key == "releases/latest":
                    lid = store["latest_id"]
                    return store["releases"].get(lid) if lid in store["releases"] else None
                if key.startswith("releases?per_page=100&page="):
                    pg = int(key.rsplit("page=", 1)[1])
                    all_r = list(store["releases"].values())
                    return all_r[(pg - 1) * 100 : pg * 100]
                if key.startswith("releases/"):
                    rid = int(key.split("/", 1)[1])
                    return store["releases"].get(rid)
                if key.startswith("https://api.mock.test/assets/"):
                    aid = int(key.rsplit("/", 1)[1])
                    return store["asset_blobs"][aid]
                return None

            store["asset_blobs"] = {}

            def req_handler(method: str, key: str, *, payload: Any = None, raw_bytes: bytes | None = None) -> Any:
                if method == "POST" and key == "releases":
                    rid = store["next_id"]
                    store["next_id"] += 1
                    rel = {
                        "id": rid,
                        "tag_name": payload["tag_name"],
                        "name": payload["name"],
                        "body": payload["body"],
                        "draft": payload["draft"],
                        "prerelease": payload["prerelease"],
                        "upload_url": f"https://uploads.mock.test/releases/{rid}/assets{{?name,label}}",
                        "assets": [],
                    }
                    store["releases"][rid] = rel
                    return rel
                if method == "POST" and key.startswith("https://uploads.mock.test/releases/"):
                    rid = int(key.split("/releases/", 1)[1].split("/", 1)[0])
                    name = urllib.parse.parse_qs(urllib.parse.urlsplit(key).query)["name"][0]
                    aid = len(store["asset_blobs"]) + 1
                    store["asset_blobs"][aid] = raw_bytes
                    rec = make_asset_record(aid, name, raw_bytes)
                    store["releases"][rid]["assets"].append(rec)
                    return rec
                if method == "PATCH" and key.startswith("releases/"):
                    rid = int(key.split("/", 1)[1])
                    if payload.get("draft") is False:
                        assets = [asset["name"] for asset in store["releases"][rid]["assets"]]
                        self.assertEqual(len(assets), 17)
                        self.assertIn("release-manifest.json", assets)
                        self.assertIn("release-manifest.json.sigstore.json", assets)
                        self.assertIn("ABI-SDK-SHA256SUMS", assets)
                        self.assertFalse(any("hya-abi-v3-sdk-" in a for a in assets))
                    if store["force_422_race"]:
                        store["force_422_race"] = False
                        raise release_ci.GitHubAPIError("already_exists", status_code=422)
                    rel = store["releases"][rid]
                    for k in ("tag_name", "name", "body", "draft", "prerelease"):
                        if k in payload:
                            rel[k] = payload[k]
                    if payload.get("make_latest") == "true":
                        store["latest_id"] = rid
                    return rel
                if method == "DELETE" and key.startswith("releases/"):
                    rid = int(key.split("/", 1)[1])
                    store["releases"].pop(rid, None)
                    return None
                raise AssertionError(f"Unhandled {method} {key}")

            env = {
                "GITHUB_REF_NAME": "v0.64.0",
                "GITHUB_SHA": sha,
                "VERSION": version,
                "ABI_VERSION": abi_v,
                "HYA_SIGSTORE_CA_BUNDLE": str(self.ca_pem),
                "RELEASE_CI_SKIP_COSIGN_VERIFY": "1",
            }

            def make_client() -> MockGitHubClient:
                c = MockGitHubClient(request_handler=req_handler)
                c.routes = mock.MagicMock()
                c.routes.get = lambda k: get_route(k, "json")
                return c

            # 1. Fresh publish: 1 POST draft, 23 uploads, 1 atomic PATCH with draft=False & make_latest="true"!
            c1 = make_client()
            with mock.patch.dict(os.environ, env, clear=False), mock.patch.object(release_ci, "client_from_env", return_value=c1):
                self.assertEqual(release_ci.main(["publish", "--notes-path", str(notes), "--dist-dir", str(dist)]), 0)
            patches = [m for m in c1.mutations if m[0] == "PATCH"]
            self.assertEqual(len(patches), 1, f"expected single atomic PATCH, got {patches}")
            self.assertEqual(patches[0][2]["draft"], False)
            self.assertEqual(patches[0][2]["make_latest"], "true")
            self.assertEqual(store["latest_id"], 100)

            # 2. Existing HEALTHY release when latest was missing: check-existing issues ONE PATCH & writes marker!
            store["latest_id"] = None
            marker = t / "noop.txt"
            c2 = make_client()
            with mock.patch.dict(os.environ, env, clear=False), mock.patch.object(release_ci, "client_from_env", return_value=c2):
                self.assertEqual(release_ci.main(["check-existing", "--marker", str(marker)]), 0)
            self.assertTrue(marker.is_file())
            self.assertEqual([m for m in c2.mutations if m[0] == "PATCH"], [("PATCH", "releases/100", {"make_latest": "true"})])
            self.assertEqual(store["latest_id"], 100)

            # 3. A missing manifest, missing signature or foreign asset remains unhealthy.
            saved_assets = list(store["releases"][100]["assets"])
            for missing in ("release-manifest.json", "release-manifest.json.sigstore.json", None):
                with self.subTest(missing=missing):
                    store["releases"][100]["assets"] = (
                        [a for a in saved_assets if a["name"] != missing] if missing else
                        [*saved_assets, make_asset_record(999, "foreign.txt", b"unexpected")]
                    )
                    c3 = make_client()
                    with mock.patch.dict(os.environ, env), mock.patch.object(release_ci, "client_from_env", return_value=c3):
                        with self.assertRaises(SystemExit):
                            release_ci.main(["publish", "--notes-path", str(notes), "--dist-dir", str(dist)])
                    self.assertEqual(c3.mutations, [])
            store["releases"][100]["assets"] = saved_assets
            sig = next(a for a in saved_assets if a["name"] == "release-manifest.json.sigstore.json")
            with mock.patch.dict(store["asset_blobs"], {sig["id"]: b"bad signature"}):
                broken = make_client()
                with mock.patch.dict(os.environ, env), mock.patch.object(release_ci, "client_from_env", return_value=broken):
                    with self.assertRaises(SystemExit):
                        release_ci.main(["check-existing"])
                self.assertEqual(broken.mutations, [])

            # 4. Higher stable release behind >100 prereleases prevents make_latest="true" on fresh publish!
            store["releases"] = {
                **{6000 + i: {"id": 6000 + i, "tag_name": f"v2.0.1-rc.{i}", "draft": False, "prerelease": True, "assets": []} for i in range(105)},
                7000: {"id": 7000, "tag_name": "v2.0.0", "draft": False, "prerelease": False, "assets": []},
            }
            store["latest_id"] = 7000
            c4 = make_client()
            with mock.patch.dict(os.environ, env, clear=False), mock.patch.object(release_ci, "client_from_env", return_value=c4):
                self.assertEqual(release_ci.main(["publish", "--notes-path", str(notes), "--dist-dir", str(dist)]), 0)
            patches4 = [m for m in c4.mutations if m[0] == "PATCH"]
            self.assertEqual(len(patches4), 1)
            self.assertEqual(patches4[0][2]["make_latest"], "false")
            self.assertEqual(store["latest_id"], 7000)

            # 5. HTTP 422 race: cleans up ONLY my_draft_id and verifies winning public release is HEALTHY!
            winning = store["releases"][101]
            store["releases"] = {101: winning}
            store["force_422_race"] = True
            # Temporarily hide winning on initial lookup, then expose it on 422 recovery.
            lookups = {"n": 0}
            orig_get_route = get_route

            def race_get_route(key: str, mode: str) -> Any:
                if key == "releases/tags/v0.64.0":
                    lookups["n"] += 1
                    return None if lookups["n"] == 1 else winning
                return orig_get_route(key, mode)

            c5 = MockGitHubClient(request_handler=req_handler)
            c5.routes = mock.MagicMock()
            c5.routes.get = lambda k: race_get_route(k, "json")
            with mock.patch.dict(os.environ, env, clear=False), mock.patch.object(release_ci, "client_from_env", return_value=c5):
                self.assertEqual(release_ci.main(["publish", "--notes-path", str(notes), "--dist-dir", str(dist)]), 0)
            self.assertTrue(any(m[0] == "DELETE" and m[1] == "releases/102" for m in c5.mutations))
            self.assertNotIn(102, store["releases"])
            self.assertIn(101, store["releases"])


if __name__ == "__main__":
    unittest.main()
