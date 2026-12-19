#!/usr/bin/env python3
"""Shared CI helpers for `.github/workflows/release.yml`.

Requires only Python 3.10+ stdlib plus `openssl` / `cosign` CLI when verifying
or creating Sigstore bundles. Do not import `tomllib` (Python 3.11+ only).
"""

from __future__ import annotations

import argparse
import base64
import concurrent.futures
import hashlib
import io
import json
import os
import pathlib
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
import zipfile
from typing import Any

TARGETS = (
    "x86_64-unknown-linux-gnu",
    "aarch64-unknown-linux-gnu",
    "aarch64-apple-darwin",
)
REQUIRED_ARTIFACTS = tuple(f"release-assets-{t}" for t in TARGETS)
ACTIVE_STATUSES = {"queued", "in_progress", "waiting", "pending", "requested"}
SUM_RE = re.compile(r"^([0-9a-f]{64})  (.+)$")
HEX40_RE = re.compile(r"^[0-9a-fA-F]{40}$")
SHA256_DIGEST_RE = re.compile(r"^sha256:([0-9a-f]{64})$")
TAG_BRANCH_RE = re.compile(r"^v[0-9]+\.[0-9]+\.[0-9]+")
VERSION_RE = re.compile(r"^[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$")
STABLE_TAG_RE = re.compile(r"^v([0-9]+)\.([0-9]+)\.([0-9]+)$")
TAG_RE = re.compile(r"^v([0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?)$")

FULCIO_OID_PREFIX = (1, 3, 6, 1, 4, 1, 57264, 1)
FULCIO_ISSUER_EXPECTED = "https://token.actions.githubusercontent.com"
FULCIO_RUNNER_EXPECTED = "github-hosted"
OFFICIAL_REPO = "chrono-foundry/hya"
OFFICIAL_OWNER_ID = "338064108"  # Matches OfficialPolicy in crates/hya-bundle-trust/src/bundle_trust/mod.rs
DETERMINISTIC_MTIME = 315532800  # 1980-01-01T00:00:00Z


class GitHubAPIError(RuntimeError):
    """GitHub REST API HTTP error carrying status code and response detail."""

    def __init__(self, message: str, *, status_code: int, detail: str = "") -> None:
        super().__init__(message)
        self.status_code = status_code
        self.detail = detail


class TagVerificationError(RuntimeError):
    """Raised when the live git tag is missing or points to the wrong commit."""


class CrossHostNoAuthRedirect(urllib.request.HTTPRedirectHandler):
    """Strip GitHub Authorization headers on cross-host redirects (S3/Azure/objects)."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        new_req = super().redirect_request(req, fp, code, msg, headers, newurl)
        if new_req is not None:
            old_parts = urllib.parse.urlsplit(req.full_url)
            new_parts = urllib.parse.urlsplit(new_req.full_url)
            if (old_parts.scheme, old_parts.netloc) != (new_parts.scheme, new_parts.netloc):
                new_req.remove_header("Authorization")
        return new_req


class GitHubClient:
    """Thin stdlib GitHub REST client for release workflow steps."""

    def __init__(self, api_url: str, repo: str, token: str) -> None:
        self.api_url = api_url.rstrip("/")
        self.repo = repo
        self.api_base = f"{self.api_url}/repos/{repo}"
        self.token = token
        self.opener = urllib.request.build_opener(CrossHostNoAuthRedirect)

    def _headers(self, accept: str) -> dict[str, str]:
        return {
            "Authorization": f"Bearer {self.token}",
            "Accept": accept,
            "X-GitHub-Api-Version": "2022-11-28",
            "User-Agent": "hya-release-workflow",
        }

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
        url = full_url if full_url is not None else f"{self.api_base}/{path}"
        if accept is None:
            accept = (
                "application/vnd.github.raw+json"
                if mode in ("text", "bytes")
                else "application/vnd.github+json"
            )
        req = urllib.request.Request(url, headers=self._headers(accept))
        try:
            with self.opener.open(req, timeout=timeout) as resp:
                raw = resp.read()
        except urllib.error.HTTPError as exc:
            if optional or (allow_404 and exc.code == 404):
                return None
            detail = exc.read().decode("utf-8", errors="replace")
            raise GitHubAPIError(
                f"GitHub API GET {path or url} failed ({exc.code}): {detail}",
                status_code=exc.code,
                detail=detail,
            ) from exc
        except urllib.error.URLError:
            if optional:
                return None
            raise
        if mode == "bytes":
            return raw
        text = raw.decode("utf-8")
        return text if mode == "text" else json.loads(text)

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
        url = full_url if full_url is not None else f"{self.api_base}/{path}"
        headers = self._headers("application/vnd.github+json")
        data: bytes | None = None
        if raw_bytes is not None:
            data = raw_bytes
            headers["Content-Type"] = content_type or "application/octet-stream"
            headers["Content-Length"] = str(len(raw_bytes))
        elif payload is not None:
            data = json.dumps(payload).encode("utf-8")
            headers["Content-Type"] = "application/json"
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with self.opener.open(req, timeout=timeout) as resp:
                body = resp.read()
                if not body:
                    return None
                return json.loads(body.decode("utf-8"))
        except urllib.error.HTTPError as exc:
            if allow_404 and exc.code == 404:
                return None
            detail = exc.read().decode("utf-8", errors="replace")
            raise GitHubAPIError(
                f"GitHub API {method} {url} failed ({exc.code}): {detail}",
                status_code=exc.code,
                detail=detail,
            ) from exc


def client_from_env() -> GitHubClient:
    return GitHubClient(
        api_url=os.environ["GITHUB_API_URL"],
        repo=os.environ["GITHUB_REPOSITORY"],
        token=os.environ["GH_TOKEN"],
    )


# ---------------------------------------------------------------------------
# TOML / Version / Checksum / Asset Helpers
# ---------------------------------------------------------------------------


def parse_toml_section_value(text: str, section: str | None, key: str) -> str | None:
    in_section = section is None
    for raw_line in text.splitlines():
        line = raw_line.split("#", 1)[0].strip()
        if not line:
            continue
        if line.startswith("[") and line.endswith("]"):
            in_section = line[1:-1].strip() == section
            continue
        if in_section:
            m = re.match(rf'^{re.escape(key)}\s*=\s*"([^"]+)"', line)
            if m:
                return m.group(1)
    return None


def resolve_crate_version(root_cargo: str, crate_cargo: str) -> str | None:
    direct = parse_toml_section_value(crate_cargo, "package", "version")
    if direct is not None:
        return direct
    in_pkg = False
    for raw_line in crate_cargo.splitlines():
        line = raw_line.split("#", 1)[0].strip()
        if line.startswith("[") and line.endswith("]"):
            in_pkg = line[1:-1].strip() == "package"
            continue
        if in_pkg and (
            re.match(r"^version\.workspace\s*=\s*true\b", line)
            or re.match(r"^version\s*=\s*\{[^}]*\bworkspace\s*=\s*true\b", line)
        ):
            return parse_toml_section_value(root_cargo, "workspace.package", "version")
    return None


def semver_core(v: str) -> tuple[int, ...]:
    return tuple(int(part) for part in v.split("-", 1)[0].split("."))


def sha256_file(path: str | os.PathLike[str]) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        while chunk := fh.read(1024 * 1024):
            h.update(chunk)
    return h.hexdigest()


def parse_checksum_text(
    text: str, label: str, expected_names: tuple[str, ...] | list[str]
) -> tuple[dict[str, str], list[str]]:
    lines = text.splitlines()
    if len(lines) != len(expected_names):
        raise ValueError(f"{label}: expected {len(expected_names)} lines, got {len(lines)}")
    parsed: dict[str, str] = {}
    for line in lines:
        m = SUM_RE.match(line)
        if not m:
            raise ValueError(f"{label}: malformed checksum line {line!r}")
        digest, name = m.group(1), m.group(2)
        if name in parsed:
            raise ValueError(f"{label}: duplicate entry {name!r}")
        parsed[name] = digest
    if set(parsed.keys()) != set(expected_names):
        raise ValueError(f"{label}: entry mismatch {sorted(parsed.keys())} != {sorted(expected_names)}")
    return parsed, lines


def parse_checksum_file(
    path: str, expected_names: tuple[str, ...] | list[str]
) -> tuple[dict[str, str], list[str]]:
    if not os.path.isfile(path):
        raise ValueError(f"missing checksum file {path}")
    with open(path, "r", encoding="utf-8") as fh:
        return parse_checksum_text(fh.read(), path, expected_names)


def expected_asset_groups(version: str, abi_version: str) -> tuple[list[str], list[tuple[str, str]]]:
    """Expected host release assets (no Native SDK archive)."""
    data_files = ["SHA256SUMS", "ABI-SDK-SHA256SUMS", "release-manifest.json"]
    sig_pairs = [(f"{name}.sigstore.json", name) for name in ("SHA256SUMS", "release-manifest.json")]
    for t in TARGETS:
        kit = f"hya-abi-v3-kit-{abi_version}-{t}.tar.gz"
        data_files.extend([f"hya-{version}-{t}.tar.xz", kit, f"abi-manifest-{t}.json"])
        sig_pairs.append((f"{kit}.sigstore.json", kit))
    return data_files, sig_pairs


def render_release_notes(changelog: str, version: str) -> str:
    footer = (
        "\nInstall or update this release with:\n\n"
        "```sh\n"
        f"curl -fsSL https://get.hyagent.ai/install.sh | sh -s -- --version {version}\n"
        "```\n\n"
        "Alternatively, install this release from GitHub Pages:\n\n"
        "```sh\n"
        f"curl -fsSL https://chrono-foundry.github.io/hya/install.sh | sh -s -- --version {version}\n"
        "```\n\n"
        "Without `--version` the installer installs the latest stable release.\n"
    )
    return changelog + footer


def content_type_for(name: str) -> str:
    if name.endswith(".json"):
        return "application/json"
    if name.endswith(".tar.gz"):
        return "application/gzip"
    if name.endswith(".tar.xz"):
        return "application/x-xz"
    return "application/octet-stream"


def assets_by_name(release: dict[str, Any]) -> dict[str, list[dict[str, Any]]]:
    grouped: dict[str, list[dict[str, Any]]] = {}
    for asset in release.get("assets", []):
        grouped.setdefault(asset.get("name", ""), []).append(asset)
    return grouped


# ---------------------------------------------------------------------------
# Compact ABI Manifest Verification & dist/ Assembly
# ---------------------------------------------------------------------------


def verify_target_abi_manifests(
    *,
    target: str,
    standalone_bytes: bytes,
    abi_version: str,
) -> tuple[bool, str]:
    """Verify standalone host `abi-manifest-<target>.json` target and schema."""
    try:
        standalone = json.loads(standalone_bytes.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        return False, f"abi-manifest-{target}.json invalid JSON: {exc}"
    if not isinstance(standalone, dict):
        return False, f"abi-manifest-{target}.json is not a JSON object"
    if "hya_version" in standalone:
        return False, f"abi-manifest-{target}.json must not contain 'hya_version'"
    if standalone.get("target") != target:
        return False, f"abi-manifest-{target}.json target {standalone.get('target')!r} != {target!r}"
    if isinstance(standalone.get("abi_major"), bool) or standalone.get("abi_major") != 3:
        return False, f"abi-manifest-{target}.json abi_major {standalone.get('abi_major')!r} != 3"
    if standalone.get("abi_semver") != abi_version:
        return False, f"abi-manifest-{target}.json abi_semver {standalone.get('abi_semver')!r} != {abi_version!r}"
    if not isinstance(standalone.get("interfaces"), dict) or not standalone["interfaces"]:
        return False, f"abi-manifest-{target}.json missing non-empty interfaces dict"
    if not isinstance(standalone.get("revisions"), dict) or not standalone["revisions"]:
        return False, f"abi-manifest-{target}.json missing non-empty revisions dict"
    if not isinstance(standalone.get("interface_table"), list) or not standalone["interface_table"]:
        return False, f"abi-manifest-{target}.json missing non-empty interface_table list"
    return True, "ok"


def release_checksum_names(version: str, abi_version: str) -> list[str]:
    names = ["./release-manifest.json"]
    for target in TARGETS:
        names.extend([f"./hya-{version}-{target}.tar.xz", f"./hya-abi-v3-kit-{abi_version}-{target}.tar.gz"])
    return names


def abi_checksum_names(abi_version: str) -> list[str]:
    names: list[str] = []
    for target in TARGETS:
        names.extend([f"./hya-abi-v3-kit-{abi_version}-{target}.tar.gz", f"./abi-manifest-{target}.json"])
    return names


def validate_release_manifest(
    doc: Any, version: str, archives: dict[str, tuple[str, int]]
) -> None:
    if (
        not isinstance(doc, dict) or doc.get("schema_version") != 1
        or doc.get("version") != version or doc.get("tag") != f"v{version}"
        or not isinstance(doc.get("targets"), dict) or set(doc["targets"]) != set(archives)
    ):
        raise ValueError("release-manifest: unexpected schema, version, tag or target set")
    for target, (digest, size) in archives.items():
        entry = doc["targets"][target]
        if (
            not isinstance(entry, dict) or entry.get("archive") != f"hya-{version}-{target}.tar.xz"
            or entry.get("sha256") != digest or entry.get("size_bytes") != size
        ):
            raise ValueError(f"release-manifest: archive metadata mismatch for {target}")


def verify_dist_manifests(dist_dir: str, *, version: str, abi_version: str) -> None:
    """Check the merged update manifest and each standalone ABI manifest before signing or publishing."""
    sums, _ = parse_checksum_file(os.path.join(dist_dir, "SHA256SUMS"), release_checksum_names(version, abi_version))
    abi_sums, _ = parse_checksum_file(
        os.path.join(dist_dir, "ABI-SDK-SHA256SUMS"), abi_checksum_names(abi_version)
    )
    manifest = pathlib.Path(dist_dir) / "release-manifest.json"
    if not manifest.is_file() or sha256_file(str(manifest)) != sums["./release-manifest.json"]:
        raise ValueError("missing or mismatched release-manifest.json")
    archives = {}
    for target in TARGETS:
        name = f"hya-{version}-{target}.tar.xz"
        kit = f"hya-abi-v3-kit-{abi_version}-{target}.tar.gz"
        if sums[f"./{kit}"] != abi_sums[f"./{kit}"]:
            raise ValueError(f"kit digest mismatch between manifests for {target}")
        for fname in (name, kit):
            path = os.path.join(dist_dir, fname)
            if not os.path.isfile(path) or sha256_file(path) != sums[f"./{fname}"]:
                raise ValueError(f"missing or mismatched {path}")
        archives[target] = (sums[f"./{name}"], os.path.getsize(os.path.join(dist_dir, name)))
    validate_release_manifest(json.loads(manifest.read_bytes()), version, archives)

    for target in TARGETS:
        manifest_name = f"abi-manifest-{target}.json"
        manifest_path = os.path.join(dist_dir, manifest_name)
        if not os.path.isfile(manifest_path) or os.path.getsize(manifest_path) == 0:
            raise ValueError(f"missing or empty manifest {manifest_path}")
        if sha256_file(manifest_path) != abi_sums[f"./{manifest_name}"]:
            raise ValueError(f"manifest digest mismatch for {manifest_path}")
        with open(manifest_path, "rb") as fh:
            standalone_bytes = fh.read()
        ok, reason = verify_target_abi_manifests(
            target=target,
            standalone_bytes=standalone_bytes,
            abi_version=abi_version,
        )
        if not ok:
            raise ValueError(reason)


def assemble_dist_from_artifacts(
    artifacts_dir: str,
    dist_dir: str,
    version: str,
    abi_version: str,
) -> None:
    shutil.rmtree(dist_dir, ignore_errors=True)
    os.makedirs(dist_dir, exist_ok=True)
    all_sha_lines: list[str] = []
    all_abi_lines: list[str] = []
    data_files, _ = expected_asset_groups(version, abi_version)
    expected_dist_files = set(data_files)
    release_manifests: dict[str, dict[str, Any]] = {}
    expected_digests: dict[str, str] = {}

    for target in TARGETS:
        directory = os.path.join(artifacts_dir, f"release-assets-{target}")
        if not os.path.isdir(directory):
            raise ValueError(f"missing artifact directory {directory}")
        archive_name = f"hya-{version}-{target}.tar.xz"
        kit_name = f"hya-abi-v3-kit-{abi_version}-{target}.tar.gz"
        manifest_name = f"abi-manifest-{target}.json"

        sha_entries, sha_lines = parse_checksum_file(
            os.path.join(directory, f"SHA256SUMS-{target}"),
            (f"./{archive_name}", f"./{kit_name}"),
        )
        abi_entries, abi_lines = parse_checksum_file(
            os.path.join(directory, f"ABI-SDK-SHA256SUMS-{target}"),
            (f"./{kit_name}", f"./{manifest_name}"),
        )
        if sha_entries[f"./{kit_name}"] != abi_entries[f"./{kit_name}"]:
            raise ValueError(f"kit digest mismatch between manifests for {target}")

        for fname, expected_hex in (
            (archive_name, sha_entries[f"./{archive_name}"]),
            (kit_name, sha_entries[f"./{kit_name}"]),
            (manifest_name, abi_entries[f"./{manifest_name}"]),
        ):
            src_path = os.path.join(directory, fname)
            if not os.path.isfile(src_path) or os.path.getsize(src_path) == 0:
                raise ValueError(f"missing or empty asset {src_path}")
            actual_hex = sha256_file(src_path)
            if actual_hex != expected_hex:
                raise ValueError(f"digest mismatch for {src_path}: {actual_hex} != {expected_hex}")
            shutil.copy2(src_path, os.path.join(dist_dir, fname))
            expected_digests[fname] = expected_hex

        path = pathlib.Path(directory) / f"release-manifest-{target}.json"
        if not path.is_file():
            raise ValueError(f"missing {path}")
        doc = json.loads(path.read_bytes())
        archive_size = os.path.getsize(os.path.join(dist_dir, archive_name))
        validate_release_manifest(doc, version, {target: (expected_digests[archive_name], archive_size)})
        release_manifests[target] = doc
        all_sha_lines.extend(sha_lines)
        all_abi_lines.extend(abi_lines)

    # Preserve the previous sorted merge order. Only each target's own build
    # may supply its archive entry, even when reusing prebuilt artifacts.
    merged = release_manifests[min(TARGETS)].copy()
    merged["targets"] = {t: release_manifests[t]["targets"][t] for t in sorted(TARGETS)}
    manifest = pathlib.Path(dist_dir) / "release-manifest.json"
    manifest.write_text(json.dumps(merged, indent=2) + "\n", encoding="utf-8")
    all_sha_lines.append(f"{sha256_file(str(manifest))}  ./release-manifest.json")

    with open(os.path.join(dist_dir, "SHA256SUMS"), "w", encoding="utf-8") as fh:
        fh.write("\n".join(all_sha_lines) + "\n")
    with open(os.path.join(dist_dir, "ABI-SDK-SHA256SUMS"), "w", encoding="utf-8") as fh:
        fh.write("\n".join(all_abi_lines) + "\n")

    actual_dist_files = set(os.listdir(dist_dir))
    if actual_dist_files != expected_dist_files:
        raise ValueError(
            f"dist/ file set mismatch: got {sorted(actual_dist_files)}, expected {sorted(expected_dist_files)}"
        )
    for fname, expected_hex in expected_digests.items():
        if sha256_file(os.path.join(dist_dir, fname)) != expected_hex:
            raise ValueError(f"dist/{fname} post-copy digest mismatch")
    verify_dist_manifests(dist_dir, version=version, abi_version=abi_version)


# ---------------------------------------------------------------------------
# Live Git Tag Verification (with annotated tag peeling)
# ---------------------------------------------------------------------------


def resolve_live_tag_sha(client: GitHubClient, tag: str) -> str:
    """Resolve live git tag `tag` (peeling annotated tags) to its target commit SHA."""
    expected_ref = f"refs/tags/{tag}"
    quoted_tag = urllib.parse.quote(tag, safe="")
    data = client.get(f"git/ref/tags/{quoted_tag}", allow_404=True)
    ref_obj: dict[str, Any] | None = None
    if isinstance(data, dict) and data.get("ref") == expected_ref:
        ref_obj = data
    elif isinstance(data, list):
        ref_obj = next((item for item in data if isinstance(item, dict) and item.get("ref") == expected_ref), None)

    if ref_obj is None:
        raise TagVerificationError(f"Live git tag '{tag}' no longer exists (retracted)")

    obj = ref_obj.get("object") or {}
    obj_type, obj_sha = obj.get("type"), obj.get("sha")
    for _ in range(10):
        if obj_type != "tag":
            break
        if not isinstance(obj_sha, str) or not HEX40_RE.match(obj_sha):
            raise TagVerificationError(f"Live git tag '{tag}' annotated object chain is invalid")
        tag_obj = client.get(f"git/tags/{obj_sha}", allow_404=True)
        if not isinstance(tag_obj, dict):
            raise TagVerificationError(f"Annotated tag object {obj_sha} for '{tag}' was not found")
        obj = tag_obj.get("object") or {}
        obj_type, obj_sha = obj.get("type"), obj.get("sha")

    if obj_type != "commit" or not isinstance(obj_sha, str) or not HEX40_RE.match(obj_sha):
        raise TagVerificationError(f"Live git tag '{tag}' resolves to non-commit {obj_type}:{obj_sha}")
    return obj_sha.lower()


def verify_live_tag_sha(client: GitHubClient, tag: str, expected_sha: str) -> str:
    """Verify live git tag still exists and peels to `expected_sha`."""
    obj_sha = resolve_live_tag_sha(client, tag)
    if obj_sha.lower() != expected_sha.lower():
        raise TagVerificationError(
            f"Live git tag '{tag}' resolves to commit:{obj_sha}, expected commit:{expected_sha}"
        )
    return obj_sha


# ---------------------------------------------------------------------------
# Cryptographic Sigstore Bundle & Fulcio Certificate Verification
# ---------------------------------------------------------------------------


def _der_read_tlv(data: bytes, offset: int) -> tuple[int, bytes, int]:
    if offset >= len(data):
        raise ValueError("DER truncated reading tag")
    tag = data[offset]
    offset += 1
    if offset >= len(data):
        raise ValueError("DER truncated reading length")
    first_len = data[offset]
    offset += 1
    if first_len < 0x80:
        length = first_len
    else:
        num_bytes = first_len & 0x7F
        if num_bytes == 0 or offset + num_bytes > len(data):
            raise ValueError("DER indefinite or truncated length")
        length = int.from_bytes(data[offset : offset + num_bytes], "big")
        offset += num_bytes
    end = offset + length
    if end > len(data):
        raise ValueError("DER element exceeds buffer")
    return tag, data[offset:end], end


def _der_iter_sequence(seq_bytes: bytes) -> list[tuple[int, bytes]]:
    items: list[tuple[int, bytes]] = []
    pos = 0
    while pos < len(seq_bytes):
        tag, val, pos = _der_read_tlv(seq_bytes, pos)
        items.append((tag, val))
    return items


def _der_decode_oid(oid_bytes: bytes) -> tuple[int, ...]:
    if not oid_bytes:
        raise ValueError("empty OID")
    first = oid_bytes[0]
    arcs = [first // 40, first % 40]
    val = 0
    in_arc = False
    for b in oid_bytes[1:]:
        in_arc = True
        val = (val << 7) | (b & 0x7F)
        if not (b & 0x80):
            arcs.append(val)
            val = 0
            in_arc = False
    if in_arc:
        raise ValueError("truncated OID arc")
    return tuple(arcs)


def parse_fulcio_extensions(cert_der: bytes) -> dict[int, str]:
    """Parse Fulcio OIDs (1.3.6.1.4.1.57264.1.<suffix>) from an X.509 DER cert."""
    tag, cert_seq, end = _der_read_tlv(cert_der, 0)
    if tag != 0x30 or end != len(cert_der):
        raise ValueError("certificate is not a single DER SEQUENCE")
    cert_items = _der_iter_sequence(cert_seq)
    if len(cert_items) < 3 or cert_items[0][0] != 0x30:
        raise ValueError("invalid X.509 certificate structure")
    tbs_items = _der_iter_sequence(cert_items[0][1])

    exts_wrapper = next((val for item_tag, val in tbs_items if item_tag == 0xA3), None)
    if exts_wrapper is None:
        return {}
    ext_seq_tag, ext_seq_bytes, ext_end = _der_read_tlv(exts_wrapper, 0)
    if ext_seq_tag != 0x30 or ext_end != len(exts_wrapper):
        raise ValueError("malformed X.509 extensions wrapper")

    fulcio: dict[int, str] = {}
    for ext_tag, ext_bytes in _der_iter_sequence(ext_seq_bytes):
        if ext_tag != 0x30:
            raise ValueError("malformed X.509 extension element")
        fields = _der_iter_sequence(ext_bytes)
        if len(fields) < 2 or fields[0][0] != 0x06:
            raise ValueError("extension missing OID")
        oid = _der_decode_oid(fields[0][1])
        if len(oid) != len(FULCIO_OID_PREFIX) + 1 or oid[:-1] != FULCIO_OID_PREFIX:
            continue
        suffix = oid[-1]
        if suffix not in (1, 8, 9, 11, 12, 13, 14, 17):
            continue
        if suffix in fulcio:
            raise ValueError(f"duplicate Fulcio extension .{suffix}")
        oct_field = fields[-1]
        if oct_field[0] != 0x04:
            raise ValueError(f"Fulcio extension .{suffix} missing OCTET STRING value")
        raw_val = oct_field[1]
        if suffix == 1:
            fulcio[suffix] = raw_val.decode("utf-8")
        else:
            inner_tag, inner_val, inner_end = _der_read_tlv(raw_val, 0)
            if inner_tag != 0x0C or inner_end != len(raw_val):
                raise ValueError(f"Fulcio extension .{suffix} is not a DER UTF8String")
            fulcio[suffix] = inner_val.decode("utf-8")
    return fulcio


def _der_to_pem(cert_der: bytes) -> bytes:
    b64 = base64.encodebytes(cert_der).decode("ascii")
    return f"-----BEGIN CERTIFICATE-----\n{b64}-----END CERTIFICATE-----\n".encode("ascii")


def resolve_expected_owner_id(
    client: GitHubClient | None,
    repo: str,
    env_owner_id: str | None = None,
) -> str:
    """Resolve expected GitHub repository owner ID for Fulcio OID .1.17 parity with OfficialPolicy."""
    if repo == OFFICIAL_REPO:
        return OFFICIAL_OWNER_ID
    candidate = (env_owner_id if env_owner_id is not None else os.environ.get("GITHUB_REPOSITORY_OWNER_ID", "")).strip()
    if candidate and candidate.isdigit():
        return candidate
    if client is not None:
        repo_meta = client.get("", full_url=client.api_base)
        owner_id = (repo_meta.get("owner") or {}).get("id") if isinstance(repo_meta, dict) else None
        if owner_id is not None and str(owner_id).isdigit():
            return str(owner_id)
    raise RuntimeError(f"cannot resolve expected repository owner ID for {repo!r}")


def verify_sigstore_bundle(
    bundle_bytes: bytes,
    *,
    repo: str,
    tag: str,
    expected_sha: str,
    expected_owner_id: str | None = None,
    blob_bytes: bytes | None = None,
    expected_digest_hex: str | None = None,
    server_url: str = "https://github.com",
    ca_bundle_path: str | None = None,
    use_cosign: bool | None = None,
) -> tuple[bool, str]:
    """Cryptographically verify a Sigstore messageSignature bundle against blob bytes/digest."""
    if not isinstance(expected_sha, str) or not HEX40_RE.match(expected_sha):
        return False, f"invalid expected_sha {expected_sha!r}"
    if expected_owner_id is None:
        if repo == OFFICIAL_REPO:
            expected_owner_id = OFFICIAL_OWNER_ID
        else:
            return False, f"expected_owner_id is required for non-official repository {repo!r}"
    if not isinstance(expected_owner_id, str) or not expected_owner_id.isdigit():
        return False, f"invalid expected_owner_id {expected_owner_id!r}"

    if blob_bytes is None and expected_digest_hex is None:
        return False, "neither blob_bytes nor expected_digest_hex provided"
    if blob_bytes is not None:
        actual_digest = hashlib.sha256(blob_bytes).digest()
        if expected_digest_hex is not None and actual_digest.hex() != expected_digest_hex.lower():
            return False, f"blob sha256 {actual_digest.hex()} != expected {expected_digest_hex}"
    else:
        assert expected_digest_hex is not None
        try:
            actual_digest = bytes.fromhex(expected_digest_hex)
        except ValueError:
            return False, f"invalid expected_digest_hex {expected_digest_hex!r}"
        if len(actual_digest) != 32:
            return False, "expected_digest_hex must be 32 bytes"

    try:
        bundle = json.loads(bundle_bytes.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        return False, f"invalid bundle JSON: {exc}"
    if not isinstance(bundle, dict):
        return False, "bundle JSON is not an object"
    if "dsseEnvelope" in bundle:
        return False, "DSSE envelopes are rejected; messageSignature required"

    msg_sig = bundle.get("messageSignature")
    if not isinstance(msg_sig, dict):
        return False, "missing messageSignature"
    msg_digest = msg_sig.get("messageDigest")
    if not isinstance(msg_digest, dict):
        return False, "missing messageSignature.messageDigest"
    if msg_digest.get("algorithm") not in ("SHA2_256", "SHA256"):
        return False, f"unsupported messageDigest algorithm {msg_digest.get('algorithm')!r}"
    try:
        claimed_digest = base64.b64decode(msg_digest.get("digest", ""), validate=True)
        sig_bytes = base64.b64decode(msg_sig.get("signature", ""), validate=True)
    except (ValueError, TypeError) as exc:
        return False, f"invalid base64 in messageSignature: {exc}"
    if claimed_digest != actual_digest:
        return False, f"bundle messageDigest {claimed_digest.hex()} != blob sha256 {actual_digest.hex()}"
    if not sig_bytes:
        return False, "empty messageSignature.signature"

    vm = bundle.get("verificationMaterial")
    if not isinstance(vm, dict):
        return False, "missing verificationMaterial"
    cert_raw_b64: str | None = None
    cert_obj = vm.get("certificate")
    if isinstance(cert_obj, dict) and isinstance(cert_obj.get("rawBytes"), str):
        cert_raw_b64 = cert_obj["rawBytes"]
    else:
        chain = (vm.get("x509CertificateChain") or {}).get("certificates") or []
        if chain and isinstance(chain[0], dict) and isinstance(chain[0].get("rawBytes"), str):
            cert_raw_b64 = chain[0]["rawBytes"]
    if not cert_raw_b64:
        return False, "missing verificationMaterial signing certificate"
    try:
        cert_der = base64.b64decode(cert_raw_b64, validate=True)
    except ValueError as exc:
        return False, f"invalid certificate base64: {exc}"

    tlog_entries = vm.get("tlogEntries")
    if not isinstance(tlog_entries, list) or not tlog_entries:
        return False, "missing tlogEntries in verificationMaterial"
    if not any(isinstance(e, dict) and (e.get("inclusionProof") or e.get("inclusionPromise")) for e in tlog_entries):
        return False, "tlogEntries lack inclusionProof/inclusionPromise"

    try:
        exts = parse_fulcio_extensions(cert_der)
    except (ValueError, UnicodeDecodeError) as exc:
        return False, f"invalid Fulcio certificate extensions: {exc}"

    expected_repo_uri = f"{server_url.rstrip('/')}/{repo}"
    expected_ref = f"refs/tags/{tag}"
    expected_signer = f"{expected_repo_uri}/.github/workflows/release.yml@{expected_ref}"

    if exts.get(8) != FULCIO_ISSUER_EXPECTED:
        return False, f"unexpected Fulcio OIDC issuer v2 {exts.get(8)!r}"
    if exts.get(17) != expected_owner_id:
        return False, f"unexpected Fulcio source repository owner ID (.1.17) {exts.get(17)!r} != {expected_owner_id!r}"
    if exts.get(12) != expected_repo_uri:
        return False, f"unexpected Fulcio source repo URI {exts.get(12)!r} != {expected_repo_uri!r}"
    if exts.get(9) != expected_signer:
        return False, f"unexpected Fulcio build signer URI {exts.get(9)!r} != {expected_signer!r}"
    cert_sha = exts.get(13)
    if not isinstance(cert_sha, str) or not HEX40_RE.match(cert_sha) or cert_sha.lower() != expected_sha.lower():
        return False, f"unexpected Fulcio source repository digest (.1.13) {cert_sha!r} != {expected_sha.lower()!r}"
    if exts.get(14) != expected_ref:
        return False, f"unexpected Fulcio source ref {exts.get(14)!r} != {expected_ref!r}"
    if exts.get(11) != FULCIO_RUNNER_EXPECTED:
        return False, f"unexpected Fulcio runner environment {exts.get(11)!r}"

    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = pathlib.Path(tmp)
        cert_der_path = tmp_path / "cert.der"
        cert_pem_path = tmp_path / "cert.pem"
        pub_pem_path = tmp_path / "pub.pem"
        sig_path = tmp_path / "sig.bin"
        cert_der_path.write_bytes(cert_der)
        cert_pem_path.write_bytes(_der_to_pem(cert_der))
        sig_path.write_bytes(sig_bytes)

        pub_proc = subprocess.run(
            ["openssl", "x509", "-inform", "DER", "-in", str(cert_der_path), "-pubkey", "-noout"],
            capture_output=True,
            check=False,
        )
        if pub_proc.returncode != 0 or not pub_proc.stdout:
            return False, f"openssl x509 pubkey extraction failed: {pub_proc.stderr.decode('utf-8', errors='replace')}"
        pub_pem_path.write_bytes(pub_proc.stdout)

        if blob_bytes is not None:
            blob_path = tmp_path / "blob.bin"
            blob_path.write_bytes(blob_bytes)
            ver_cmd = [
                "openssl", "dgst", "-sha256", "-verify", str(pub_pem_path),
                "-signature", str(sig_path), str(blob_path),
            ]
        else:
            dig_path = tmp_path / "digest.bin"
            dig_path.write_bytes(actual_digest)
            ver_cmd = [
                "openssl", "pkeyutl", "-verify", "-pubin", "-inkey", str(pub_pem_path),
                "-in", str(dig_path), "-sigfile", str(sig_path), "-pkeyopt", "digest:sha256",
            ]
        ver_proc = subprocess.run(ver_cmd, capture_output=True, text=True, check=False)
        if ver_proc.returncode != 0:
            return False, f"leaf signature verification failed: {ver_proc.stderr.strip() or ver_proc.stdout.strip()}"

        effective_ca = ca_bundle_path or os.environ.get("HYA_SIGSTORE_CA_BUNDLE") or ""
        if effective_ca:
            ca_proc = subprocess.run(
                ["openssl", "verify", "-no_check_time", "-CAfile", effective_ca, str(cert_pem_path)],
                capture_output=True,
                text=True,
                check=False,
            )
            if ca_proc.returncode != 0:
                return False, f"certificate chain verification failed: {ca_proc.stderr.strip() or ca_proc.stdout.strip()}"

        should_run_cosign = use_cosign
        if should_run_cosign is None:
            should_run_cosign = (
                blob_bytes is not None
                and os.environ.get("RELEASE_CI_SKIP_COSIGN_VERIFY") != "1"
                and shutil.which("cosign") is not None
            )
        if should_run_cosign:
            if blob_bytes is None:
                return False, "cosign verify-blob requires blob_bytes"
            bundle_path = tmp_path / "bundle.sigstore.json"
            bundle_path.write_bytes(bundle_bytes)
            cosign_proc = subprocess.run(
                [
                    "cosign", "verify-blob", "--bundle", str(bundle_path),
                    "--certificate-identity", expected_signer,
                    "--certificate-oidc-issuer", FULCIO_ISSUER_EXPECTED,
                    str(tmp_path / "blob.bin"),
                ],
                capture_output=True,
                text=True,
                check=False,
            )
            if cosign_proc.returncode != 0:
                return False, f"cosign verify-blob failed: {cosign_proc.stderr.strip() or cosign_proc.stdout.strip()}"

    return True, "ok"


def _download_release_asset(client: GitHubClient, asset: dict[str, Any]) -> bytes:
    if api_url := asset.get("url"):
        return client.get("", mode="bytes", full_url=api_url, accept="application/octet-stream", timeout=120)
    if (aid := asset.get("id")) is not None:
        return client.get(f"releases/assets/{aid}", mode="bytes", accept="application/octet-stream", timeout=120)
    if dl_url := asset.get("browser_download_url"):
        return client.get("", mode="bytes", full_url=dl_url, accept="application/octet-stream", timeout=120)
    raise ValueError(f"release asset {asset.get('name')!r} has no download URL or id")


def verify_existing_public_release(
    client: GitHubClient,
    release: dict[str, Any] | None,
    *,
    tag: str,
    expected_sha: str,
    version: str,
    abi_version: str,
    expected_owner_id: str | None = None,
    server_url: str = "https://github.com",
    ca_bundle_path: str | None = None,
    use_cosign: bool | None = None,
) -> tuple[bool, str]:
    """Self-contained cryptographic health check of an existing public release."""
    if not release or release.get("draft") is not False:
        return False, "no public release exists"
    if release.get("tag_name") != tag:
        return False, f"public release tag_name {release.get('tag_name')!r} != {tag!r}"

    try:
        resolved_owner_id = (
            expected_owner_id
            if expected_owner_id is not None
            else resolve_expected_owner_id(client, client.repo)
        )
    except (RuntimeError, urllib.error.URLError) as exc:
        return False, f"failed to resolve expected repository owner ID: {exc}"

    try:
        verify_live_tag_sha(client, tag, expected_sha)
    except TagVerificationError:
        raise
    except (RuntimeError, urllib.error.URLError) as exc:
        return False, f"failed to verify live git tag: {exc}"

    data_files, sig_pairs = expected_asset_groups(version, abi_version)
    sig_names = [s for s, _ in sig_pairs]
    expected_all = set(data_files) | set(sig_names)
    grouped = assets_by_name(release)
    extra_assets = sorted(set(grouped.keys()) - expected_all)
    if extra_assets:
        return False, f"unexpected foreign release asset(s): {extra_assets}"

    asset_digests: dict[str, str] = {}
    asset_objs: dict[str, dict[str, Any]] = {}
    for name in data_files:
        entries = grouped.get(name, [])
        if len(entries) != 1:
            return False, f"expected 1 asset for {name}, found {len(entries)}"
        a = entries[0]
        if a.get("state") != "uploaded" or (a.get("size") or 0) <= 0:
            return False, f"asset {name} not uploaded or empty"
        m = SHA256_DIGEST_RE.match(a.get("digest") or "")
        if not m:
            return False, f"asset {name} missing sha256 digest ({a.get('digest')!r})"
        asset_digests[name] = m.group(1)
        asset_objs[name] = a

    for sig_name in sig_names:
        entries = grouped.get(sig_name, [])
        if len(entries) != 1:
            return False, f"expected 1 asset for {sig_name}, found {len(entries)}"
        a = entries[0]
        if a.get("state") != "uploaded" or (a.get("size") or 0) <= 0:
            return False, f"signature asset {sig_name} not uploaded or empty"
        asset_objs[sig_name] = a

    signed_blobs = [target_name for _, target_name in sig_pairs]
    manifest_files = [f"abi-manifest-{t}.json" for t in TARGETS]
    verified_data_downloads = list(dict.fromkeys(["SHA256SUMS", "ABI-SDK-SHA256SUMS", *manifest_files, *signed_blobs]))
    download_names = list(dict.fromkeys([*verified_data_downloads, *sig_names]))
    downloaded: dict[str, bytes] = {}
    try:
        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
            futs = {name: pool.submit(_download_release_asset, client, asset_objs[name]) for name in download_names}
            for name, fut in futs.items():
                downloaded[name] = fut.result()
    except (RuntimeError, urllib.error.URLError, ValueError, OSError) as exc:
        return False, f"failed to download release assets for verification: {exc}"

    for name in verified_data_downloads:
        raw = downloaded[name]
        if len(raw) != asset_objs[name].get("size"):
            return False, f"downloaded {name} size {len(raw)} != release asset size {asset_objs[name].get('size')}"
        actual_hex = hashlib.sha256(raw).hexdigest()
        if actual_hex != asset_digests[name]:
            return False, f"downloaded {name} sha256 {actual_hex} != release digest {asset_digests[name]}"

    expected_sha_entries = release_checksum_names(version, abi_version)
    expected_abi_entries = abi_checksum_names(abi_version)
    archives = {}
    for t in TARGETS:
        archive = f"hya-{version}-{t}.tar.xz"
        archives[t] = (asset_digests[archive], asset_objs[archive]["size"])

    try:
        validate_release_manifest(json.loads(downloaded["release-manifest.json"]), version, archives)
        sha_map, _ = parse_checksum_text(downloaded["SHA256SUMS"].decode("utf-8"), "SHA256SUMS", expected_sha_entries)
        abi_map, _ = parse_checksum_text(
            downloaded["ABI-SDK-SHA256SUMS"].decode("utf-8"), "ABI-SDK-SHA256SUMS", expected_abi_entries
        )
    except (UnicodeDecodeError, ValueError) as exc:
        return False, f"checksum manifest validation failed: {exc}"

    for rel_name, listed_hex in list(sha_map.items()) + list(abi_map.items()):
        fname = rel_name[2:] if rel_name.startswith("./") else rel_name
        if asset_digests.get(fname) != listed_hex:
            return False, f"manifest entry {fname} ({listed_hex}) != release asset digest ({asset_digests.get(fname)})"

    will_use_cosign = use_cosign is True or (
        use_cosign is None
        and os.environ.get("RELEASE_CI_SKIP_COSIGN_VERIFY") != "1"
        and shutil.which("cosign") is not None
    )
    if will_use_cosign:
        init_proc = subprocess.run(["cosign", "initialize"], capture_output=True, text=True, check=False)
        if init_proc.returncode != 0:
            return False, f"cosign initialize failed: {init_proc.stderr.strip() or init_proc.stdout.strip()}"

    def _verify_one(pair: tuple[str, str]) -> tuple[str, bool, str]:
        sig_name, target_name = pair
        ok, reason = verify_sigstore_bundle(
            downloaded[sig_name],
            repo=client.repo,
            tag=tag,
            expected_sha=expected_sha,
            expected_owner_id=resolved_owner_id,
            blob_bytes=downloaded[target_name],
            expected_digest_hex=asset_digests[target_name],
            server_url=server_url,
            ca_bundle_path=ca_bundle_path,
            use_cosign=use_cosign,
        )
        return sig_name, ok, reason

    with concurrent.futures.ThreadPoolExecutor(max_workers=len(sig_pairs)) as pool:
        for sig_name, ok, reason in pool.map(_verify_one, sig_pairs):
            if not ok:
                return False, f"{sig_name} verification failed: {reason}"

    for t in TARGETS:
        ok, reason = verify_target_abi_manifests(
            target=t,
            standalone_bytes=downloaded[f"abi-manifest-{t}.json"],
            abi_version=abi_version,
        )
        if not ok:
            return False, reason

    return True, "ok"


# ---------------------------------------------------------------------------
# Donor Filtering, Merged-PR Base Resolution, & Provenance Verification
# ---------------------------------------------------------------------------


def pr_base_matches_main_repo(pr: dict[str, Any], repo: str) -> bool:
    base = pr.get("base") or {}
    if base.get("ref") != "main":
        return False
    base_repo = base.get("repo") or {}
    full_name = base_repo.get("full_name")
    if full_name is not None:
        return full_name == repo
    repo_url = (base_repo.get("url") or "").rstrip("/")
    return bool(repo_url) and repo_url.endswith(f"/repos/{repo}")


def is_allowed_donor_run(run: dict[str, Any], repo: str, current_run_id: int) -> bool:
    """Filter candidate donor workflow runs.

    On GitHub's REST API, `workflow_run["pull_requests"]` becomes `[]` immediately
    when a PR is merged, so same-repo `pull_request` runs with empty `pull_requests`
    are admitted here and verified via `GET /commits/<head_sha>/pulls` during
    provenance validation.
    """
    if run.get("id") == current_run_id:
        return False
    if (run.get("head_repository") or {}).get("full_name") != repo:
        return False
    event = run.get("event")
    head_branch = run.get("head_branch") or ""
    if event in ("push", "schedule", "workflow_dispatch"):
        return head_branch == "main"
    if event == "pull_request":
        if not head_branch or TAG_BRANCH_RE.match(head_branch):
            return False
        prs = run.get("pull_requests")
        if not prs:
            return True
        if isinstance(prs, list):
            return any(isinstance(pr, dict) and pr_base_matches_main_repo(pr, repo) for pr in prs)
    return False


class DonorMetadataCache:
    """Per-run cache for donor tree SHAs, PR target resolution, ancestry, and recipe digests."""

    def __init__(
        self,
        client: GitHubClient,
        *,
        anchor_sha: str,
        anchor_tree_sha: str,
        anchor_wf_sha256: str,
        anchor_script_sha256: str,
    ) -> None:
        self.client = client
        self.tree_cache: dict[str, str | None] = {anchor_sha: anchor_tree_sha}
        self.wf_sha256_cache: dict[str, str | None] = {anchor_sha: anchor_wf_sha256}
        self.script_sha256_cache: dict[str, str | None] = {anchor_sha: anchor_script_sha256}
        self.base_on_main_cache: dict[str, bool] = {}
        self.commit_pulls_cache: dict[str, list[dict[str, Any]]] = {}

    def tree_sha_for(self, ref_sha: str | None) -> str | None:
        if not ref_sha:
            return None
        if ref_sha not in self.tree_cache:
            data = self.client.get(f"commits/{ref_sha}", optional=True)
            self.tree_cache[ref_sha] = (data or {}).get("commit", {}).get("tree", {}).get("sha")
        return self.tree_cache[ref_sha]

    def populate_trees(self, shas: list[str | None]) -> None:
        unknown = [s for s in dict.fromkeys(shas) if s and s not in self.tree_cache]
        if not unknown:
            return

        def fetch_tree(s: str) -> tuple[str, str | None]:
            data = self.client.get(f"commits/{s}", optional=True)
            return s, (data or {}).get("commit", {}).get("tree", {}).get("sha")

        with concurrent.futures.ThreadPoolExecutor(max_workers=min(8, len(unknown))) as pool:
            for s, t in pool.map(fetch_tree, unknown):
                self.tree_cache[s] = t

    def pr_targets_main(self, run: dict[str, Any]) -> bool:
        """Confirm a `pull_request` donor run targets `main` in `self.client.repo`.

        Uses `run['pull_requests']` when populated; falls back to `GET /commits/<head_sha>/pulls`
        when `run['pull_requests']` is empty (the standard GitHub API state once a PR is merged).
        """
        head_sha = run.get("head_sha") or ""
        if not HEX40_RE.match(head_sha):
            return False
        prs = run.get("pull_requests")
        if isinstance(prs, list) and prs:
            return any(isinstance(pr, dict) and pr_base_matches_main_repo(pr, self.client.repo) for pr in prs)
        if head_sha not in self.commit_pulls_cache:
            data = self.client.get(f"commits/{head_sha}/pulls", optional=True)
            self.commit_pulls_cache[head_sha] = data if isinstance(data, list) else []
        return any(
            isinstance(pr, dict)
            and pr_base_matches_main_repo(pr, self.client.repo)
            and ((pr.get("head") or {}).get("sha") == head_sha or pr.get("merged_at") is not None)
            for pr in self.commit_pulls_cache[head_sha]
        )

    def is_commit_on_main(self, ref_sha: str) -> bool:
        if ref_sha not in self.base_on_main_cache:
            cmp_data = self.client.get(f"compare/{ref_sha}...main?per_page=1", optional=True)
            self.base_on_main_cache[ref_sha] = bool(
                cmp_data and cmp_data.get("status") in ("identical", "ahead")
            )
        return self.base_on_main_cache[ref_sha]

    def workflow_sha256_at_ref(self, ref_sha: str) -> str | None:
        if ref_sha not in self.wf_sha256_cache:
            raw = self.client.get(
                f"contents/.github/workflows/release.yml?ref={ref_sha}",
                mode="bytes",
                optional=True,
            )
            self.wf_sha256_cache[ref_sha] = hashlib.sha256(raw).hexdigest() if raw is not None else None
        return self.wf_sha256_cache[ref_sha]

    def script_sha256_at_ref(self, ref_sha: str) -> str | None:
        if ref_sha not in self.script_sha256_cache:
            raw = self.client.get(
                f"contents/.github/scripts/release_ci.py?ref={ref_sha}",
                mode="bytes",
                optional=True,
            )
            self.script_sha256_cache[ref_sha] = hashlib.sha256(raw).hexdigest() if raw is not None else None
        return self.script_sha256_cache[ref_sha]


def verify_provenance_records(
    provs: list[tuple[str, Any]],
    *,
    run: dict[str, Any],
    expected_tree_sha: str,
    expected_wf_sha256: str,
    expected_script_sha256: str,
    cache: DonorMetadataCache,
) -> tuple[bool, str]:
    event = run.get("event")
    if event == "pull_request" and not cache.pr_targets_main(run):
        return (
            False,
            f"pull_request donor run {run.get('id')} has no PR targeting main in {cache.client.repo}",
        )

    for target, prov in provs:
        if not isinstance(prov, dict):
            return False, f"build-provenance-{target}.json is not a JSON object"
        if prov.get("target") != target:
            return False, f"build-provenance-{target}.json target mismatch {prov.get('target')!r}"
        if prov.get("source_tree_sha") != expected_tree_sha:
            return False, f"build-provenance-{target}.json source_tree_sha mismatch"
        if prov.get("release_workflow_sha256") != expected_wf_sha256:
            return False, f"build-provenance-{target}.json release_workflow_sha256 mismatch"
        if prov.get("release_script_sha256") != expected_script_sha256:
            return False, f"build-provenance-{target}.json release_script_sha256 mismatch"
        if prov.get("event_name") != event:
            return False, f"build-provenance-{target}.json event_name {prov.get('event_name')!r} != {event!r}"
        if event == "pull_request":
            pr_base_sha = prov.get("pr_base_sha")
            if not isinstance(pr_base_sha, str) or not HEX40_RE.match(pr_base_sha):
                return False, f"build-provenance-{target}.json invalid pr_base_sha {pr_base_sha!r}"
            if not cache.is_commit_on_main(pr_base_sha):
                return False, f"pull_request base {pr_base_sha[:12]} is not on main"
            if cache.workflow_sha256_at_ref(pr_base_sha) != expected_wf_sha256:
                return False, f"pull_request base {pr_base_sha[:12]} release.yml sha256 mismatch"
            if cache.script_sha256_at_ref(pr_base_sha) != expected_script_sha256:
                return False, f"pull_request base {pr_base_sha[:12]} release_ci.py sha256 mismatch"
    return True, "ok"


def _iter_donor_batches(items: list[dict[str, Any]]) -> list[list[dict[str, Any]]]:
    """Slice newest-first donor candidates into a small initial batch of 4 then batches of 8."""
    if not items:
        return []
    batches = [items[:4]]
    for i in range(4, len(items), 8):
        batches.append(items[i : i + 8])
    return batches


def donor_artifacts_for_run(client: GitHubClient, run_id: int) -> dict[str, str] | None:
    data = client.get(f"actions/runs/{run_id}/artifacts?per_page=30", optional=True)
    if not data:
        return None
    found: dict[str, str] = {}
    for art in data.get("artifacts", []):
        name = art.get("name")
        url = art.get("archive_download_url")
        if name in REQUIRED_ARTIFACTS and url and not art.get("expired", False):
            found[name] = url
    return found if len(found) == len(REQUIRED_ARTIFACTS) else None


def safe_extract_zip(zip_bytes: bytes, dest_dir: str) -> None:
    dest_real = os.path.realpath(dest_dir)
    with zipfile.ZipFile(io.BytesIO(zip_bytes)) as zf:
        for info in zf.infolist():
            if info.is_dir():
                continue
            target_path = os.path.realpath(os.path.join(dest_real, info.filename))
            if not (target_path == dest_real or target_path.startswith(dest_real + os.sep)):
                raise ValueError(f"unsafe zip path {info.filename!r}")
            os.makedirs(os.path.dirname(target_path), exist_ok=True)
            with zf.open(info, "r") as src, open(target_path, "wb") as dst:
                shutil.copyfileobj(src, dst)


# ---------------------------------------------------------------------------
# Subcommand: validate (metadata alignment + RELEASE_NOTES.md)
# ---------------------------------------------------------------------------


def cmd_validate(_args: argparse.Namespace) -> int:
    tag = os.environ["GITHUB_REF_NAME"]
    m = TAG_RE.match(tag)
    if not m:
        raise SystemExit(f"release tag '{tag}' must match vx.x.x[-suffix]")
    version = m.group(1)

    client = client_from_env()
    sha = os.environ["GITHUB_SHA"]

    requests_map = {
        "commit": (f"commits/{sha}", "json"),
        "versions": (f"contents/versions.toml?ref={sha}", "text"),
        "root_cargo": (f"contents/Cargo.toml?ref={sha}", "text"),
        "backend_cargo": (f"contents/crates/hya-backend/Cargo.toml?ref={sha}", "text"),
        "frontend": (f"contents/packages/hya-tui/frontend-version.ts?ref={sha}", "text"),
        "changelog": (f"contents/CHANGELOG.md?ref={sha}", "text"),
        "workflow": (f"contents/.github/workflows/release.yml?ref={sha}", "bytes"),
    }
    results: dict[str, Any] = {}
    with concurrent.futures.ThreadPoolExecutor(max_workers=len(requests_map)) as pool:
        futs = {k: pool.submit(client.get, p, mode=mode) for k, (p, mode) in requests_map.items()}
        for k, fut in futs.items():
            try:
                results[k] = fut.result()
            except RuntimeError as exc:
                raise SystemExit(str(exc))

    cargo_version = resolve_crate_version(results["root_cargo"], results["backend_cargo"])
    manifest_version = parse_toml_section_value(results["versions"], None, "version")
    abi_version = parse_toml_section_value(results["versions"], None, "abi_version")
    minimum_backend = parse_toml_section_value(results["versions"], None, "minimum_backend_version")
    fe_ver_m = re.search(r'export const frontendVersion\s*=\s*"([^"]+)"', results["frontend"])
    fe_min_m = re.search(r'export const minimumBackendVersion\s*=\s*"([^"]+)"', results["frontend"])
    frontend_version = fe_ver_m.group(1) if fe_ver_m else None
    frontend_minimum = fe_min_m.group(1) if fe_min_m else None

    if cargo_version != version:
        raise SystemExit(f"hya-backend Cargo version '{cargo_version}' != tag version '{version}'")
    if manifest_version != version:
        raise SystemExit(f"versions.toml version '{manifest_version}' != tag version '{version}'")
    if frontend_version != version:
        raise SystemExit(f"frontend-version.ts frontendVersion '{frontend_version}' != tag version '{version}'")
    if not abi_version:
        raise SystemExit("versions.toml abi_version is missing")
    if not minimum_backend or frontend_minimum != minimum_backend:
        raise SystemExit(
            f"minimum_backend_version mismatch: versions.toml='{minimum_backend}' vs frontend='{frontend_minimum}'"
        )
    if semver_core(version) < semver_core(minimum_backend):
        raise SystemExit(f"version '{version}' < minimum_backend_version '{minimum_backend}'")

    changelog = results["changelog"]
    if not changelog.strip():
        raise SystemExit("CHANGELOG.md is empty")
    first_heading = next((line for line in changelog.splitlines() if line.startswith("# ")), "")
    if first_heading != f"# {version}":
        raise SystemExit(f"CHANGELOG.md top heading '{first_heading}' != '# {version}'")

    with open("RELEASE_NOTES.md", "w", encoding="utf-8") as fh:
        fh.write(render_release_notes(changelog, version))

    tag_tree_sha = results["commit"]["commit"]["tree"]["sha"]
    tag_workflow_sha256 = hashlib.sha256(results["workflow"]).hexdigest()
    tag_script_sha256 = sha256_file(__file__)
    with open(os.environ["GITHUB_ENV"], "a", encoding="utf-8") as fh:
        fh.write(f"VERSION={version}\n")
        fh.write(f"ABI_VERSION={abi_version}\n")
        fh.write(f"TAG_TREE_SHA={tag_tree_sha}\n")
        fh.write(f"TAG_WORKFLOW_SHA256={tag_workflow_sha256}\n")
        fh.write(f"TAG_SCRIPT_SHA256={tag_script_sha256}\n")
    print(f"Validated {tag} (commit={sha[:12]}, tree={tag_tree_sha[:12]}, abi={abi_version})")
    return 0


# ---------------------------------------------------------------------------
# Subcommand: check-existing & Release Classification
# ---------------------------------------------------------------------------


def list_all_releases(client: GitHubClient) -> list[dict[str, Any]]:
    """Paginate ALL `/repos/$REPO/releases?per_page=100` pages until exhausted."""
    all_releases: list[dict[str, Any]] = []
    page = 1
    while True:
        batch = client.get(f"releases?per_page=100&page={page}") or []
        all_releases.extend(batch)
        if len(batch) < 100:
            break
        page += 1
    return all_releases


def parse_stable_semver(tag_name: str | None) -> tuple[int, int, int] | None:
    m = STABLE_TAG_RE.match(tag_name or "")
    return (int(m.group(1)), int(m.group(2)), int(m.group(3))) if m else None


def _has_higher_stable_in_list(releases: list[dict[str, Any]], tag: str, cur_ver: tuple[int, int, int]) -> bool:
    for rel in releases:
        if rel.get("draft") or rel.get("prerelease"):
            continue
        other_tag = rel.get("tag_name") or ""
        if other_tag == tag:
            continue
        other_ver = parse_stable_semver(other_tag)
        if other_ver is not None and other_ver > cur_ver:
            return True
    return False


def should_be_latest(client: GitHubClient, tag: str, version: str) -> bool:
    """Return True iff `tag` is a stable release and no published stable release has a higher semver."""
    if "-" in version:
        return False
    cur_ver = parse_stable_semver(tag)
    if cur_ver is None:
        return False
    return not _has_higher_stable_in_list(list_all_releases(client), tag, cur_ver)


def maybe_promote_existing_latest(
    client: GitHubClient, *, release_id: int, tag: str, version: str
) -> bool:
    """For an already-healthy stable public release, issue one single PATCH if it should be `latest`."""
    if "-" in version:
        return False
    cur_ver = parse_stable_semver(tag)
    if cur_ver is None:
        return False
    if _has_higher_stable_in_list(list_all_releases(client), tag, cur_ver):
        return False
    latest = client.get("releases/latest", allow_404=True)
    latest_ver = (
        parse_stable_semver(latest.get("tag_name"))
        if isinstance(latest, dict) and not latest.get("draft") and not latest.get("prerelease")
        else None
    )
    if latest_ver is None or latest_ver < cur_ver:
        client.request("PATCH", f"releases/{release_id}", payload={"make_latest": "true"})
        return True
    return False


def classify_existing_release(
    client: GitHubClient,
    existing: dict[str, Any] | None,
    *,
    tag: str,
    expected_sha: str,
    version: str,
    abi_version: str,
    server_url: str = "https://github.com",
    expected_owner_id: str | None = None,
    ca_bundle_path: str | None = None,
    use_cosign: bool | None = None,
) -> tuple[str, str]:
    """Classify an existing release lookup into NOT_FOUND, HEALTHY, or UNHEALTHY."""
    if existing is None or existing.get("draft") is True:
        return "NOT_FOUND", "no published release exists"
    if existing.get("draft") is not False:
        return "UNHEALTHY", f"indeterminate draft state {existing.get('draft')!r}"
    try:
        healthy, reason = verify_existing_public_release(
            client,
            existing,
            tag=tag,
            expected_sha=expected_sha,
            version=version,
            abi_version=abi_version,
            expected_owner_id=expected_owner_id,
            server_url=server_url,
            ca_bundle_path=ca_bundle_path,
            use_cosign=use_cosign,
        )
    except (TagVerificationError, RuntimeError, urllib.error.URLError) as exc:
        return "UNHEALTHY", str(exc)
    return ("HEALTHY", "ok") if healthy else ("UNHEALTHY", reason)


def cmd_check_existing(args: argparse.Namespace) -> int:
    client = client_from_env()
    tag = os.environ["GITHUB_REF_NAME"]
    sha = os.environ["GITHUB_SHA"]
    version = os.environ["VERSION"]
    abi_version = os.environ["ABI_VERSION"]
    server_url = os.environ.get("GITHUB_SERVER_URL", "https://github.com").rstrip("/")

    quoted_tag = urllib.parse.quote(tag, safe="")
    try:
        existing = client.get(f"releases/tags/{quoted_tag}", allow_404=True)
    except (RuntimeError, urllib.error.URLError) as exc:
        raise SystemExit(f"Fail-closed error querying existing release {tag}: {exc}")

    state, reason = classify_existing_release(
        client,
        existing,
        tag=tag,
        expected_sha=sha,
        version=version,
        abi_version=abi_version,
        server_url=server_url,
    )
    if state == "NOT_FOUND":
        return 0
    if state == "HEALTHY":
        assert isinstance(existing, dict) and isinstance(existing.get("id"), int)
        try:
            promoted = maybe_promote_existing_latest(client, release_id=existing["id"], tag=tag, version=version)
        except (RuntimeError, urllib.error.URLError) as exc:
            raise SystemExit(f"Failed to promote existing healthy release {tag} to latest: {exc}")
        if args.marker:
            with open(args.marker, "w", encoding="utf-8") as fh:
                fh.write("noop=true\n")
        print(
            f"Release {tag} is already published and verified "
            f"(promoted_latest={promoted}); skipping signing and upload."
        )
        return 0

    raise SystemExit(
        f"Existing public release {tag} failed verification ({reason}); "
        "failing closed to avoid mutating an already-published release."
    )


# ---------------------------------------------------------------------------
# Subcommand: donor-acquire (batched Phase 2 lookup + optional polling)
# ---------------------------------------------------------------------------


def _write_github_output(pairs: dict[str, str]) -> None:
    gh_out = os.environ.get("GITHUB_OUTPUT", "")
    if not gh_out:
        return
    with open(gh_out, "a", encoding="utf-8") as fh:
        for k, v in pairs.items():
            fh.write(f"{k}={v}\n")


def _resolve_donor_metadata(client: GitHubClient, github_sha: str) -> tuple[str, str, str, str, str]:
    """Return `(version, abi_version, tag_tree_sha, tag_wf_sha256, tag_script_sha256)`."""
    env_vals = tuple(
        os.environ.get(k, "")
        for k in ("VERSION", "ABI_VERSION", "TAG_TREE_SHA", "TAG_WORKFLOW_SHA256", "TAG_SCRIPT_SHA256")
    )
    if all(env_vals):
        return env_vals  # type: ignore[return-value]

    tag = os.environ.get("GITHUB_REF_NAME", "")
    m = TAG_RE.match(tag)
    if not m:
        raise SystemExit(f"release tag '{tag}' must match vx.x.x[-suffix]")
    version = os.environ.get("VERSION") or m.group(1)

    reqs = {
        "commit": (f"commits/{github_sha}", "json"),
        "versions": (f"contents/versions.toml?ref={github_sha}", "text"),
        "root_cargo": (f"contents/Cargo.toml?ref={github_sha}", "text"),
        "workflow": (f"contents/.github/workflows/release.yml?ref={github_sha}", "bytes"),
    }
    res: dict[str, Any] = {}
    with concurrent.futures.ThreadPoolExecutor(max_workers=len(reqs)) as pool:
        futs = {k: pool.submit(client.get, p, mode=mode) for k, (p, mode) in reqs.items()}
        for k, fut in futs.items():
            try:
                res[k] = fut.result()
            except RuntimeError as exc:
                raise SystemExit(str(exc))

    abi_version = parse_toml_section_value(res["versions"], None, "abi_version")
    if not abi_version:
        raise SystemExit("versions.toml abi_version is missing")
    tag_tree_sha = res["commit"]["commit"]["tree"]["sha"]
    tag_wf_sha256 = hashlib.sha256(res["workflow"]).hexdigest()
    tag_script_sha256 = sha256_file(__file__)
    return version, abi_version, tag_tree_sha, tag_wf_sha256, tag_script_sha256


def cmd_donor_acquire(args: argparse.Namespace) -> int:
    out_path = args.out_path
    client = client_from_env()
    github_sha = os.environ["GITHUB_SHA"]
    (
        version,
        abi_version,
        tag_tree_sha,
        tag_workflow_sha256,
        tag_script_sha256,
    ) = _resolve_donor_metadata(client, github_sha)
    current_run_id = int(os.environ["GITHUB_RUN_ID"])
    poll_timeout = (
        float(args.max_wait_seconds)
        if getattr(args, "max_wait_seconds", None) is not None
        else float(os.environ.get("DONOR_POLL_TIMEOUT_SECONDS", "1800"))
    )
    poll_interval = float(os.environ.get("DONOR_POLL_INTERVAL_SECONDS", "5"))

    cache = DonorMetadataCache(
        client,
        anchor_sha=github_sha,
        anchor_tree_sha=tag_tree_sha,
        anchor_wf_sha256=tag_workflow_sha256,
        anchor_script_sha256=tag_script_sha256,
    )
    tried_completed_ids: set[int] = set()
    rejected_active_ids: set[int] = set()

    def download_and_verify_donor(run: dict[str, Any], artifacts_map: dict[str, str]) -> tuple[bool, str]:
        if run.get("event") == "pull_request" and not cache.pr_targets_main(run):
            return False, f"pull_request donor run {run.get('id')} has no PR targeting main in {client.repo}"

        shutil.rmtree("artifacts", ignore_errors=True)
        shutil.rmtree("dist", ignore_errors=True)
        os.makedirs("artifacts", exist_ok=True)
        os.makedirs("dist", exist_ok=True)
        try:
            def fetch_and_unzip(item: tuple[str, str]) -> None:
                art_name, art_url = item
                data = client.get(
                    "", mode="bytes", full_url=art_url, accept="application/vnd.github+json", timeout=120
                )
                dest = os.path.join("artifacts", art_name)
                os.makedirs(dest, exist_ok=True)
                safe_extract_zip(data, dest)

            with concurrent.futures.ThreadPoolExecutor(max_workers=3) as pool:
                list(pool.map(fetch_and_unzip, artifacts_map.items()))

            provs: list[tuple[str, Any]] = []
            for target in TARGETS:
                prov_path = os.path.join("artifacts", f"release-assets-{target}", f"build-provenance-{target}.json")
                if not os.path.isfile(prov_path):
                    raise ValueError(f"missing {prov_path}")
                with open(prov_path, "r", encoding="utf-8") as fh:
                    provs.append((target, json.load(fh)))

            ok, reason = verify_provenance_records(
                provs,
                run=run,
                expected_tree_sha=tag_tree_sha,
                expected_wf_sha256=tag_workflow_sha256,
                expected_script_sha256=tag_script_sha256,
                cache=cache,
            )
            if not ok:
                raise ValueError(reason)

            assemble_dist_from_artifacts("artifacts", "dist", version, abi_version)
            with open(out_path, "w", encoding="utf-8") as fh:
                json.dump({"run_id": run["id"], "event": run.get("event"), "head_sha": run.get("head_sha")}, fh)
            print(
                f"Verified donor hit: run {run['id']} "
                f"(event={run.get('event')}, head_sha={str(run.get('head_sha', ''))[:12]})"
            )
            return True, "ok"
        except (
            RuntimeError,
            urllib.error.HTTPError,
            urllib.error.URLError,
            zipfile.BadZipFile,
            OSError,
            ValueError,
            KeyError,
            json.JSONDecodeError,
        ) as exc:
            shutil.rmtree("artifacts", ignore_errors=True)
            shutil.rmtree("dist", ignore_errors=True)
            return False, str(exc)

    def is_active_producer_eligible(run: dict[str, Any]) -> bool:
        jobs_data = client.get(f"actions/runs/{run['id']}/jobs?per_page=100", optional=True)
        if not jobs_data:
            return False
        jobs = jobs_data.get("jobs", [])
        plan_jobs = [j for j in jobs if j.get("name") == "plan release build"]
        build_jobs = [j for j in jobs if j.get("name") == "build" or str(j.get("name", "")).startswith("build ")]
        bad = ("failure", "cancelled", "timed_out", "skipped", "action_required")
        if any(pj.get("status") == "completed" and pj.get("conclusion") in bad for pj in plan_jobs):
            return False
        if (
            plan_jobs
            and all(pj.get("status") == "completed" for pj in plan_jobs)
            and build_jobs
            and all(bj.get("status") == "completed" and bj.get("conclusion") == "skipped" for bj in build_jobs)
        ):
            return False
        for bj in build_jobs:
            if bj.get("status") == "completed" and bj.get("conclusion") in bad:
                return False
            for step in bj.get("steps", []):
                if step.get("name") == "Mode prebuild" and step.get("status") == "completed":
                    if step.get("conclusion") in ("skipped", "failure", "cancelled", "timed_out"):
                        return False
        return True

    deadline = time.monotonic() + max(0.0, poll_timeout)
    has_active_donor = False
    while True:
        # Phase 1: exact-SHA completed runs first (0 commits/<sha> calls on hit).
        exact_completed = client.get(
            f"actions/workflows/release.yml/runs?head_sha={github_sha}&status=completed&per_page=100"
        ).get("workflow_runs", [])
        for run in exact_completed:
            rid = run.get("id")
            if rid in tried_completed_ids or not is_allowed_donor_run(run, client.repo, current_run_id):
                continue
            if run.get("conclusion") != "success":
                continue
            artifacts = donor_artifacts_for_run(client, rid)
            if artifacts is None:
                tried_completed_ids.add(rid)
                continue
            ok, reason = download_and_verify_donor(run, artifacts)
            if ok:
                _write_github_output({"donor_ready": "true", "active_donor": "false"})
                return 0
            print(f"Discarding exact-SHA donor run {rid}: {reason}", flush=True)
            tried_completed_ids.add(rid)

        # Phase 2: newest-first batched scan (first 4, then batches of 8) returning on first valid hit.
        for page in (1, 2, 3):
            page_runs = client.get(
                f"actions/workflows/release.yml/runs?status=completed&per_page=100&page={page}"
            ).get("workflow_runs", [])
            eligible = [
                r
                for r in page_runs
                if r.get("id") not in tried_completed_ids
                and is_allowed_donor_run(r, client.repo, current_run_id)
                and r.get("conclusion") == "success"
            ]
            for batch in _iter_donor_batches(eligible):
                with concurrent.futures.ThreadPoolExecutor(max_workers=len(batch)) as pool:
                    art_results = list(pool.map(lambda r: (r, donor_artifacts_for_run(client, r["id"])), batch))
                for run, arts in art_results:
                    if arts is None:
                        tried_completed_ids.add(run["id"])
                        continue
                    h = run.get("head_sha")
                    if h != github_sha and cache.tree_sha_for(h) != tag_tree_sha:
                        tried_completed_ids.add(run["id"])
                        continue
                    ok, reason = download_and_verify_donor(run, arts)
                    if ok:
                        _write_github_output({"donor_ready": "true", "active_donor": "false"})
                        return 0
                    print(f"Discarding tree-matched donor run {run['id']}: {reason}", flush=True)
                    tried_completed_ids.add(run["id"])
            if len(page_runs) < 100:
                break

        # Phase 3: inspect active matching producer runs once (even when poll_timeout == 0).
        exact_recent = client.get(
            f"actions/workflows/release.yml/runs?head_sha={github_sha}&per_page=30"
        ).get("workflow_runs", [])
        all_recent = client.get("actions/workflows/release.yml/runs?per_page=100").get("workflow_runs", [])
        seen_active: set[int] = set()
        active_candidates = []
        for run in exact_recent + all_recent:
            rid = run.get("id")
            if rid in seen_active or rid in rejected_active_ids:
                continue
            seen_active.add(rid)
            if run.get("status") not in ACTIVE_STATUSES or not is_allowed_donor_run(run, client.repo, current_run_id):
                continue
            active_candidates.append(run)

        cache.populate_trees([r.get("head_sha") for r in active_candidates if r.get("head_sha") != github_sha])
        matching_active = []
        for run in active_candidates:
            h = run.get("head_sha")
            if h != github_sha and cache.tree_cache.get(h) != tag_tree_sha:
                continue
            if run.get("event") == "pull_request" and not cache.pr_targets_main(run):
                rejected_active_ids.add(run["id"])
                continue
            if is_active_producer_eligible(run):
                matching_active.append(run)
            else:
                print(f"Ignoring non-producer active run {run['id']} (0s wait)", flush=True)
                rejected_active_ids.add(run["id"])

        has_active_donor = bool(matching_active)
        if matching_active and poll_timeout > 0.0 and time.monotonic() < deadline:
            ids = ", ".join(f"{r['id']}({r['status']})" for r in matching_active)
            print(f"Waiting for in-flight matching release pre-build run(s): {ids}", flush=True)
            time.sleep(min(poll_interval, max(0.0, deadline - time.monotonic())))
            continue
        break

    _write_github_output({"donor_ready": "false", "active_donor": "true" if has_active_donor else "false"})
    if has_active_donor:
        print("Matching in-flight release pre-build detected (active_donor=true); deferring wait outside release-publish.")
    else:
        print("No valid pre-built release-assets donor found (active_donor=false); falling back to build job.")
    return 0


# ---------------------------------------------------------------------------
# Subcommand: sign (parallel cosign sign-blob with retries)
# ---------------------------------------------------------------------------


def cmd_sign(args: argparse.Namespace) -> int:
    dist_dir = args.dist_dir
    signing_config = args.signing_config
    version = os.environ["VERSION"]
    abi_version = os.environ["ABI_VERSION"]
    retry_sleep = float(os.environ.get("SIGN_RETRY_SLEEP_SECONDS", "15"))

    try:
        verify_dist_manifests(dist_dir, version=version, abi_version=abi_version)
    except ValueError as exc:
        raise SystemExit(f"Pre-sign manifest verification failed: {exc}")

    _, sig_pairs = expected_asset_groups(version, abi_version)
    sign_targets = [os.path.join(dist_dir, name) for _, name in sig_pairs]

    def sign_one(archive_path: str) -> None:
        bundle_path = f"{archive_path}.sigstore.json"
        last_err = ""
        for attempt in range(1, 4):
            proc = subprocess.run(
                [
                    "cosign", "sign-blob", "--yes", "--signing-config", signing_config,
                    "--bundle", bundle_path, archive_path,
                ],
                capture_output=True,
                text=True,
                check=False,
            )
            if proc.returncode == 0 and os.path.isfile(bundle_path) and os.path.getsize(bundle_path) > 0:
                return
            last_err = proc.stderr.strip() or proc.stdout.strip() or f"exit {proc.returncode}"
            if attempt < 3:
                time.sleep(retry_sleep)
        raise RuntimeError(f"Failed to sign {archive_path} after 3 attempts: {last_err}")

    with concurrent.futures.ThreadPoolExecutor(max_workers=len(sign_targets)) as pool:
        futs = [pool.submit(sign_one, path) for path in sign_targets]
        errors: list[str] = []
        for fut in futs:
            try:
                fut.result()
            except Exception as exc:
                errors.append(str(exc))
        if errors:
            raise SystemExit("\n".join(errors))

    for path in sign_targets:
        bundle_path = f"{path}.sigstore.json"
        if not os.path.isfile(bundle_path) or os.path.getsize(bundle_path) == 0:
            raise SystemExit(f"Missing or empty Sigstore bundle {bundle_path}")
    print(f"Signed {len(sign_targets)} release assets with Rekor v2 Sigstore bundles.")
    return 0


# ---------------------------------------------------------------------------
# Subcommand: publish (single-pool draft upload + single atomic PATCH)
# ---------------------------------------------------------------------------


def cmd_publish(args: argparse.Namespace) -> int:
    client = client_from_env()
    tag = os.environ["GITHUB_REF_NAME"]
    sha = os.environ["GITHUB_SHA"]
    version = os.environ["VERSION"]
    abi_version = os.environ["ABI_VERSION"]
    server_url = os.environ.get("GITHUB_SERVER_URL", "https://github.com").rstrip("/")
    notes_path = args.notes_path or os.environ.get("RELEASE_NOTES_PATH", "RELEASE_NOTES.md")
    dist_dir = args.dist_dir or os.environ.get("DIST_DIR", "dist")
    retry_sleep = float(os.environ.get("UPLOAD_RETRY_SLEEP_SECONDS", "2"))

    data_files, sig_pairs = expected_asset_groups(version, abi_version)
    sig_names = [s for s, _ in sig_pairs]
    all_files = [*data_files, *sig_names]
    owned_asset_names = set(all_files)

    all_meta: dict[str, tuple[int, str]] = {}
    for name in all_files:
        path = os.path.join(dist_dir, name)
        if not os.path.isfile(path) or os.path.getsize(path) == 0:
            raise SystemExit(f"Expected local release asset missing or empty: {path}")
        all_meta[name] = (os.path.getsize(path), f"sha256:{sha256_file(path)}")

    try:
        verify_dist_manifests(dist_dir, version=version, abi_version=abi_version)
    except ValueError as exc:
        raise SystemExit(f"Pre-publish manifest verification failed: {exc}")

    is_prerelease = "-" in version
    quoted_tag = urllib.parse.quote(tag, safe="")
    try:
        existing_pub = client.get(f"releases/tags/{quoted_tag}", allow_404=True)
    except (RuntimeError, urllib.error.URLError) as exc:
        raise SystemExit(f"Fail-closed error querying existing release {tag}: {exc}")

    rel_state, reason = classify_existing_release(
        client,
        existing_pub,
        tag=tag,
        expected_sha=sha,
        version=version,
        abi_version=abi_version,
        server_url=server_url,
    )
    if rel_state == "HEALTHY":
        assert isinstance(existing_pub, dict) and isinstance(existing_pub.get("id"), int)
        promoted = maybe_promote_existing_latest(client, release_id=existing_pub["id"], tag=tag, version=version)
        print(
            f"Release {tag} is already published and verified "
            f"(promoted_latest={promoted}; idempotent no-op)."
        )
        return 0
    if rel_state != "NOT_FOUND":
        raise SystemExit(
            f"Existing public release {tag} failed verification ({reason}); "
            "refusing to delete or mutate assets on an already-published release (fail-closed)."
        )

    with open(notes_path, "r", encoding="utf-8") as fh:
        release_notes = fh.read()

    try:
        verify_live_tag_sha(client, tag, sha)
    except TagVerificationError as exc:
        raise SystemExit(f"Aborting release publish: {exc}")

    my_draft = client.request(
        "POST",
        "releases",
        payload={
            "tag_name": tag,
            "target_commitish": sha,
            "name": tag,
            "body": release_notes,
            "draft": True,
            "prerelease": is_prerelease,
        },
    )
    if not my_draft or my_draft.get("draft") is not True or not my_draft.get("id"):
        raise SystemExit(f"Expected new draft release for {tag}, got: {my_draft}")

    my_draft_id = my_draft["id"]
    upload_url = my_draft.get("upload_url")
    upload_base = (
        re.sub(r"\{[^}]*\}$", "", upload_url)
        if upload_url
        else f"https://uploads.github.com/repos/{client.repo}/releases/{my_draft_id}/assets"
    )

    def upload_one_asset(name: str) -> Any:
        with open(os.path.join(dist_dir, name), "rb") as fh:
            payload = fh.read()
        expected_size, expected_digest = all_meta[name]
        target_url = f"{upload_base}?name={urllib.parse.quote(name, safe='')}"
        for attempt in range(1, 4):
            try:
                return client.request(
                    "POST",
                    None,
                    full_url=target_url,
                    raw_bytes=payload,
                    content_type=content_type_for(name),
                    timeout=180,
                )
            except (RuntimeError, urllib.error.URLError, TimeoutError) as exc:
                if attempt == 3:
                    raise SystemExit(f"Failed to upload release asset {name} after 3 attempts: {exc}")
                time.sleep(retry_sleep)
                refreshed = client.get(f"releases/{my_draft_id}")
                if not refreshed:
                    raise SystemExit(f"Refusing to continue uploading to release {my_draft_id}: not found")
                entries = assets_by_name(refreshed).get(name, [])
                if len(entries) == 1:
                    a = entries[0]
                    digest_ok = a.get("digest") == expected_digest or (
                        name.endswith(".sigstore.json") and a.get("digest") is None
                    )
                    if a.get("state") == "uploaded" and a.get("size") == expected_size and digest_ok:
                        return a
                if entries:
                    raise SystemExit(
                        f"Release {my_draft_id} has partial/conflicting asset state for {name}; failing closed without DELETE."
                    )

    # Upload all files to the draft in a single pool.
    with concurrent.futures.ThreadPoolExecutor(max_workers=10) as pool:
        for fut in [pool.submit(upload_one_asset, name) for name in all_files]:
            fut.result()

    # Verify all uploaded assets and digests on the draft once before publishing.
    verified = client.get(f"releases/{my_draft_id}")
    if not verified or verified.get("draft") is not True:
        raise SystemExit(
            f"Refusing to publish release {my_draft_id} for {tag}: draft state={verified.get('draft') if verified else None!r}"
        )
    grouped = assets_by_name(verified)
    extra = sorted(set(grouped.keys()) - owned_asset_names)
    if extra:
        raise SystemExit(f"Verification failed: unexpected foreign release asset(s) {extra}")
    for name in all_files:
        size, digest = all_meta[name]
        entries = grouped.get(name, [])
        if len(entries) != 1:
            raise SystemExit(f"Verification failed for {name}: expected 1 asset, found {len(entries)}")
        a = entries[0]
        digest_ok = a.get("digest") == digest or (name.endswith(".sigstore.json") and a.get("digest") is None)
        if a.get("state") != "uploaded" or a.get("size") != size or not digest_ok:
            raise SystemExit(
                f"Verification failed for {name}: state={a.get('state')}, size={a.get('size')}!={size}, "
                f"digest={a.get('digest')}!={digest}"
            )

    try:
        verify_live_tag_sha(client, tag, sha)
    except TagVerificationError as exc:
        raise SystemExit(f"Aborting final publish (leaving unpublished draft {my_draft_id}): {exc}")

    make_latest = should_be_latest(client, tag, version)
    try:
        published = client.request(
            "PATCH",
            f"releases/{my_draft_id}",
            payload={
                "tag_name": tag,
                "name": tag,
                "body": release_notes,
                "draft": False,
                "prerelease": is_prerelease,
                "make_latest": "true" if make_latest else "false",
            },
        )
    except GitHubAPIError as exc:
        if exc.status_code == 422:
            raced_pub = client.get(f"releases/tags/{quoted_tag}", allow_404=True)
            if (
                isinstance(raced_pub, dict)
                and raced_pub.get("draft") is False
                and raced_pub.get("id") not in (None, my_draft_id)
            ):
                public_id = raced_pub["id"]
                try:
                    my_draft_check = client.get(f"releases/{my_draft_id}", allow_404=True)
                    if isinstance(my_draft_check, dict) and my_draft_check.get("draft") is True:
                        client.request("DELETE", f"releases/{my_draft_id}", allow_404=True)
                except (RuntimeError, urllib.error.URLError) as del_exc:
                    print(f"Warning: failed to delete superseded draft {my_draft_id}: {del_exc}", file=sys.stderr)
                raced_state, raced_reason = classify_existing_release(
                    client,
                    raced_pub,
                    tag=tag,
                    expected_sha=sha,
                    version=version,
                    abi_version=abi_version,
                    server_url=server_url,
                )
                if raced_state == "HEALTHY":
                    promoted = maybe_promote_existing_latest(client, release_id=public_id, tag=tag, version=version)
                    print(
                        f"Release {tag} was concurrently published (id={public_id}) and verified "
                        f"(promoted_latest={promoted}); cleaned up superseded draft {my_draft_id}."
                    )
                    return 0
                raise SystemExit(
                    f"Concurrent public release {tag} (id={public_id}) failed verification ({raced_reason}); "
                    f"cleaned up superseded draft {my_draft_id} and failing closed."
                )
        raise SystemExit(str(exc))

    if (
        not published
        or published.get("draft") is not False
        or published.get("tag_name") != tag
        or published.get("id") != my_draft_id
    ):
        raise SystemExit(
            f"Atomic publish failed for {tag}: response draft={published.get('draft') if published else None}"
        )

    print(
        f"Published release {tag} (id={my_draft_id}, prerelease={is_prerelease}, "
        f"make_latest={make_latest}, assets={len(all_files)})"
    )
    return 0


# ---------------------------------------------------------------------------
# Subcommand: plan (plan job)
# ---------------------------------------------------------------------------


def cmd_plan(_args: argparse.Namespace) -> int:
    client = client_from_env()
    check_sha = os.environ["CHECK_SHA"]
    event_name = os.environ["EVENT_NAME"]
    push_before = os.environ.get("PUSH_BEFORE", "")
    current_run_id = int(os.environ["GITHUB_RUN_ID"])

    def metadata_aligns(
        version: str,
        versions_txt: str,
        root_cargo: str,
        backend_cargo: str,
        frontend_txt: str,
        changelog_txt: str,
    ) -> bool:
        if not version or not VERSION_RE.match(version):
            return False
        cargo_version = resolve_crate_version(root_cargo, backend_cargo)
        minimum_backend = parse_toml_section_value(versions_txt, None, "minimum_backend_version")
        fe_ver_m = re.search(r'export const frontendVersion\s*=\s*"([^"]+)"', frontend_txt)
        fe_min_m = re.search(r'export const minimumBackendVersion\s*=\s*"([^"]+)"', frontend_txt)
        frontend_version = fe_ver_m.group(1) if fe_ver_m else None
        frontend_minimum = fe_min_m.group(1) if fe_min_m else None
        if cargo_version != version or frontend_version != version:
            return False
        if not minimum_backend or frontend_minimum != minimum_backend:
            return False
        if semver_core(version) < semver_core(minimum_backend):
            return False
        first_heading = next((line for line in changelog_txt.splitlines() if line.startswith("# ")), "")
        return bool(changelog_txt.strip()) and first_heading == f"# {version}"

    def tag_exists_exact(version: str) -> bool:
        expected = f"refs/tags/v{version}"
        data = client.get(f"git/ref/tags/v{version}", allow_404=True)
        if isinstance(data, dict):
            return data.get("ref") == expected
        if isinstance(data, list):
            return any(item.get("ref") == expected for item in data)
        return False

    def verify_donor_run(
        run: dict[str, Any],
        artifacts_map: dict[str, str],
        tree_sha: str,
        expected_wf_sha256: str,
        expected_script_sha256: str,
        cache: DonorMetadataCache,
    ) -> bool:
        if run.get("event") == "pull_request" and not cache.pr_targets_main(run):
            return False

        def read_prov(target: str) -> tuple[str, Any]:
            raw_zip = client.get(
                "",
                mode="bytes",
                full_url=artifacts_map[f"release-assets-{target}"],
                accept="application/vnd.github+json",
                timeout=120,
            )
            with zipfile.ZipFile(io.BytesIO(raw_zip)) as zf:
                with zf.open(f"build-provenance-{target}.json", "r") as fh:
                    return target, json.loads(fh.read().decode("utf-8"))

        try:
            with concurrent.futures.ThreadPoolExecutor(max_workers=3) as pool:
                provs = list(pool.map(read_prov, TARGETS))
        except (
            RuntimeError,
            urllib.error.HTTPError,
            urllib.error.URLError,
            zipfile.BadZipFile,
            KeyError,
            json.JSONDecodeError,
            OSError,
        ):
            return False

        ok, _ = verify_provenance_records(
            provs,
            run=run,
            expected_tree_sha=tree_sha,
            expected_wf_sha256=expected_wf_sha256,
            expected_script_sha256=expected_script_sha256,
            cache=cache,
        )
        return ok

    def has_prebuilt_donor(tree_sha: str, expected_wf_sha256: str, expected_script_sha256: str) -> bool:
        cache = DonorMetadataCache(
            client,
            anchor_sha=check_sha,
            anchor_tree_sha=tree_sha,
            anchor_wf_sha256=expected_wf_sha256,
            anchor_script_sha256=expected_script_sha256,
        )
        seen_ids: set[int] = set()

        # Phase 1: exact-SHA completed runs first.
        exact = client.get(
            f"actions/workflows/release.yml/runs?head_sha={check_sha}&status=completed&per_page=100"
        ).get("workflow_runs", [])
        for run in exact:
            rid = run.get("id")
            if rid in seen_ids or not is_allowed_donor_run(run, client.repo, current_run_id):
                continue
            seen_ids.add(rid)
            if run.get("conclusion") != "success":
                continue
            arts = donor_artifacts_for_run(client, rid)
            if arts and verify_donor_run(run, arts, tree_sha, expected_wf_sha256, expected_script_sha256, cache):
                print(f"Existing verified exact-SHA donor run {rid} already covers tree {tree_sha[:12]}")
                return True

        # Phase 2: newest-first batched scan returning on first valid hit.
        for page in (1, 2, 3):
            page_runs = client.get(
                f"actions/workflows/release.yml/runs?status=completed&per_page=100&page={page}"
            ).get("workflow_runs", [])
            eligible = []
            for run in page_runs:
                rid = run.get("id")
                if rid in seen_ids or not is_allowed_donor_run(run, client.repo, current_run_id):
                    continue
                seen_ids.add(rid)
                if run.get("conclusion") == "success":
                    eligible.append(run)
            for batch in _iter_donor_batches(eligible):
                with concurrent.futures.ThreadPoolExecutor(max_workers=len(batch)) as pool:
                    art_pairs = list(pool.map(lambda r: (r, donor_artifacts_for_run(client, r["id"])), batch))
                for run, arts in art_pairs:
                    if arts is None:
                        continue
                    h = run.get("head_sha")
                    if h != check_sha and cache.tree_sha_for(h) != tree_sha:
                        continue
                    if verify_donor_run(run, arts, tree_sha, expected_wf_sha256, expected_script_sha256, cache):
                        print(f"Existing verified donor run {run['id']} already covers tree {tree_sha[:12]}")
                        return True
            if len(page_runs) < 100:
                break
        return False

    def is_warm_cache_path(path: str) -> bool:
        return (
            path in ("Cargo.lock", "Cargo.toml", "rust-toolchain.toml", ".github/workflows/release.yml")
            or path.endswith("/Cargo.toml")
        )

    requests_map = {
        "commit": (f"commits/{check_sha}", "json"),
        "versions": (f"contents/versions.toml?ref={check_sha}", "text"),
        "root_cargo": (f"contents/Cargo.toml?ref={check_sha}", "text"),
        "backend_cargo": (f"contents/crates/hya-backend/Cargo.toml?ref={check_sha}", "text"),
        "frontend": (f"contents/packages/hya-tui/frontend-version.ts?ref={check_sha}", "text"),
        "changelog": (f"contents/CHANGELOG.md?ref={check_sha}", "text"),
        "workflow": (f"contents/.github/workflows/release.yml?ref={check_sha}", "bytes"),
    }
    res: dict[str, Any] = {}
    with concurrent.futures.ThreadPoolExecutor(max_workers=len(requests_map)) as pool:
        futs = {k: pool.submit(client.get, p, mode=mode) for k, (p, mode) in requests_map.items()}
        for k, fut in futs.items():
            try:
                res[k] = fut.result()
            except RuntimeError as exc:
                raise SystemExit(str(exc))

    tree_sha = res["commit"]["commit"]["tree"]["sha"]
    expected_wf_sha256 = hashlib.sha256(res["workflow"]).hexdigest()
    expected_script_sha256 = sha256_file(__file__)
    version = parse_toml_section_value(res["versions"], None, "version") or ""
    aligned = metadata_aligns(
        version,
        res["versions"],
        res["root_cargo"],
        res["backend_cargo"],
        res["frontend"],
        res["changelog"],
    )
    tagged = tag_exists_exact(version) if version else True

    mode = "skip"
    if not tagged and aligned:
        mode = (
            "skip"
            if has_prebuilt_donor(tree_sha, expected_wf_sha256, expected_script_sha256)
            else "prebuild"
        )
    elif event_name in ("schedule", "workflow_dispatch"):
        mode = "warm-cache"
    elif event_name == "push":
        if not push_before or set(push_before) == {"0"}:
            mode = "warm-cache"
        else:
            cmp_data = client.get(f"compare/{push_before}...{check_sha}", optional=True)
            if cmp_data is None:
                mode = "warm-cache"
            else:
                files = [f.get("filename", "") for f in cmp_data.get("files", [])]
                mode = "warm-cache" if any(is_warm_cache_path(p) for p in files) else "skip"

    with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as fh:
        fh.write(f"mode={mode}\n")
        fh.write(f"version={version}\n")
    print(
        f"plan: event={event_name} sha={check_sha[:12]} tree={tree_sha[:12]} "
        f"version={version} tagged={tagged} aligned={aligned} -> mode={mode}"
    )
    return 0


# ---------------------------------------------------------------------------
# Subcommands: abi-verify, deterministic-tar, build-provenance, fallback-prepare
# ---------------------------------------------------------------------------


def cmd_abi_verify(args: argparse.Namespace) -> int:
    with open(args.abi_info, "r", encoding="utf-8") as fh:
        binary = json.load(fh)
    assert binary.pop("hya_version") == args.version, "hya_version mismatch"
    assert binary["abi_major"] == 3
    assert binary.get("target") == args.target, f"target mismatch: {binary.get('target')!r} != {args.target!r}"
    interfaces = binary["interfaces"]
    revisions = binary["revisions"]
    assert interfaces["hya.native.v3.host.SessionStore"] == 1
    assert revisions["hya.native.v3.host.SessionStore"] >= 1
    assert interfaces.keys() == revisions.keys()
    with open(args.out_manifest, "w", encoding="utf-8") as fh:
        json.dump(binary, fh, indent=2)
        fh.write("\n")
    return 0


def write_deterministic_tar(root_dir: str, package_dir: str, out_stream: Any) -> None:
    """Write a deterministic PAX tar stream of `root_dir/package_dir` in sorted POSIX order."""
    base = pathlib.Path(root_dir)
    pkg_root = base / package_dir
    if not pkg_root.exists():
        raise FileNotFoundError(f"package directory does not exist: {pkg_root}")

    rel_entries: list[str] = []
    for dirpath, dirnames, filenames in os.walk(pkg_root, followlinks=False):
        dirnames.sort()
        filenames.sort()
        rel_dir = os.path.relpath(dirpath, base).replace(os.sep, "/")
        rel_entries.append(rel_dir)
        for name in filenames:
            rel_entries.append(f"{rel_dir}/{name}")
        for name in dirnames:
            if os.path.islink(os.path.join(dirpath, name)):
                rel_entries.append(f"{rel_dir}/{name}")

    rel_entries = sorted(set(rel_entries), key=lambda p: p.encode("utf-8"))
    with tarfile.open(fileobj=out_stream, mode="w|", format=tarfile.PAX_FORMAT) as tf:
        for arcname in rel_entries:
            full_path = os.path.join(root_dir, arcname)
            ti = tf.gettarinfo(full_path, arcname=arcname)
            ti.uid = 0
            ti.gid = 0
            ti.uname = ""
            ti.gname = ""
            ti.mtime = DETERMINISTIC_MTIME
            ti.pax_headers = {}
            if ti.isfile():
                with open(full_path, "rb") as fh:
                    tf.addfile(ti, fh)
            else:
                tf.addfile(ti)


def cmd_deterministic_tar(args: argparse.Namespace) -> int:
    write_deterministic_tar(args.root_dir, args.package_dir, sys.stdout.buffer)
    sys.stdout.buffer.flush()
    return 0


def cmd_build_provenance(args: argparse.Namespace) -> int:
    tree_sha = subprocess.check_output(["git", "rev-parse", "HEAD^{tree}"], text=True).strip()
    workspace = os.environ.get("GITHUB_WORKSPACE", ".")
    wf_path = os.path.join(workspace, ".github", "workflows", "release.yml")
    script_path = os.path.join(workspace, ".github", "scripts", "release_ci.py")
    provenance = {
        "target": args.target,
        "source_tree_sha": tree_sha,
        "release_workflow_sha256": sha256_file(wf_path),
        "release_script_sha256": sha256_file(script_path),
        "event_name": os.environ["GITHUB_EVENT_NAME"],
        "pr_base_sha": os.environ.get("PR_BASE_SHA", ""),
    }
    with open(args.out_path, "w", encoding="utf-8") as fh:
        json.dump(provenance, fh, indent=2, sort_keys=True)
        fh.write("\n")
    return 0


def cmd_fallback_prepare(args: argparse.Namespace) -> int:
    version = args.version
    meta_env_path = args.meta_env
    client = client_from_env()
    sha = os.environ["GITHUB_SHA"]

    paths = {
        "changelog": f"contents/CHANGELOG.md?ref={sha}",
        "versions": f"contents/versions.toml?ref={sha}",
        "root_cargo": f"contents/Cargo.toml?ref={sha}",
    }
    res: dict[str, str] = {}
    with concurrent.futures.ThreadPoolExecutor(max_workers=len(paths)) as pool:
        futs = {k: pool.submit(client.get, p, mode="text") for k, p in paths.items()}
        for k, fut in futs.items():
            try:
                res[k] = fut.result()
            except RuntimeError as exc:
                raise SystemExit(str(exc))

    abi_version = parse_toml_section_value(res["versions"], None, "abi_version")
    if not abi_version:
        raise SystemExit("versions.toml abi_version is missing")

    with open("RELEASE_NOTES.md", "w", encoding="utf-8") as fh:
        fh.write(render_release_notes(res["changelog"], version))

    try:
        assemble_dist_from_artifacts("artifacts", "dist", version, abi_version)
    except ValueError as exc:
        raise SystemExit(str(exc))

    with open(meta_env_path, "w", encoding="utf-8") as fh:
        fh.write(f"ABI_VERSION={abi_version}\n")
    print(f"Verified fallback release assets (abi={abi_version})")
    return 0


# ---------------------------------------------------------------------------
# CLI Entrypoint
# ---------------------------------------------------------------------------


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("validate").set_defaults(func=cmd_validate)

    p_chk = sub.add_parser("check-existing")
    p_chk.add_argument("--marker", default="")
    p_chk.set_defaults(func=cmd_check_existing)

    p_acq = sub.add_parser("donor-acquire")
    p_acq.add_argument("out_path")
    p_acq.add_argument("--max-wait-seconds", type=float, default=None)
    p_acq.set_defaults(func=cmd_donor_acquire)

    p_sign = sub.add_parser("sign")
    p_sign.add_argument("--signing-config", required=True)
    p_sign.add_argument("--dist-dir", default="dist")
    p_sign.set_defaults(func=cmd_sign)

    p_pub = sub.add_parser("publish")
    p_pub.add_argument("--notes-path", default="")
    p_pub.add_argument("--dist-dir", default="")
    p_pub.set_defaults(func=cmd_publish)

    sub.add_parser("plan").set_defaults(func=cmd_plan)

    p_abi = sub.add_parser("abi-verify")
    p_abi.add_argument("abi_info")
    p_abi.add_argument("out_manifest")
    p_abi.add_argument("version")
    p_abi.add_argument("target")
    p_abi.set_defaults(func=cmd_abi_verify)

    p_tar = sub.add_parser("deterministic-tar")
    p_tar.add_argument("root_dir")
    p_tar.add_argument("package_dir")
    p_tar.set_defaults(func=cmd_deterministic_tar)

    p_prov = sub.add_parser("build-provenance")
    p_prov.add_argument("out_path")
    p_prov.add_argument("target")
    p_prov.set_defaults(func=cmd_build_provenance)

    p_fb = sub.add_parser("fallback-prepare")
    p_fb.add_argument("version")
    p_fb.add_argument("meta_env")
    p_fb.set_defaults(func=cmd_fallback_prepare)

    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    raise SystemExit(main())
