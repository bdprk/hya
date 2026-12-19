#!/usr/bin/env python3
"""SDK version gate and offline release assembly. Never publish from this script."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import tarfile
import tomllib

from release_ci import TARGETS, client_from_env, list_all_releases, verify_live_tag_sha

ROOT = Path(__file__).resolve().parents[2]
SDK = 'crates/hya-bundle-sdk/Cargo.toml'
BUS = 'crates/hya-bus/Cargo.toml'
LOG = 'sdk/CHANGELOG.md'
LEDGER = 'crates/hya-native-v3-wire/src/lifecycle.json'
CRATES = ('hya-bus', 'hya-bundle-sdk', 'hya-api', 'hya-native-v3-wire',
          'hya-domain', 'hya-proto-build', 'hya-protojson')
INPUTS = ('sdk/', 'packages/hya-tui-sdk/', 'proto/hya/native/v3/', 'proto/hya/v2/',
          *(f'crates/{name}/' for name in CRATES))
FILES = {'rust-toolchain.toml', 'scripts/package-sdk-components.py',
         'crates/xtask/src/package_abi_v3_sdk.rs', 'crates/xtask/src/package_bundle.rs',
         'crates/xtask/src/workspace.rs', 'docs/developers/native-abi.md',
         'docs/developers/protocol-and-sdk.md', 'docs/developers/hya-bus.md',
         'docs/developers/tui-extensions.md', '.github/scripts/sdk_release.py'}


def git(*args):
    return subprocess.check_output(['git', *args], cwd=ROOT)


def version(text):
    if not re.fullmatch(r'(?:0|[1-9][0-9]*)(?:\.(?:0|[1-9][0-9]*)){2}', text):
        raise ValueError(f'expected canonical SDK X.Y.Z, got {text!r}')
    return tuple(map(int, text.split('.')))


def check_step(old, new, kind):
    major, minor, patch = version(old)
    expected = {'major': (major + 1, 0, 0), 'minor': (major, minor + 1, 0),
                'patch': (major, minor, patch + 1)}[kind]
    if version(new) != expected:
        raise ValueError(f'{kind} after {old} requires {".".join(map(str, expected))}, got {new}')


def check_publish(client, tag, sha):
    verify_live_tag_sha(client, tag, sha)
    if client.get(f'compare/{sha}...main?per_page=1')['status'] not in ('ahead', 'identical'):
        raise ValueError('SDK tag must be on main')
    runs = client.get(f'actions/workflows/ci.yml/runs?head_sha={sha}&event=push&branch=main')['workflow_runs']
    if not runs or runs[0]['conclusion'] != 'success':
        raise ValueError('missing green main CI for SDK tag')
    jobs = client.get(f"actions/runs/{runs[0]['id']}/jobs?per_page=100")['jobs']
    if not any(j['name'] == 'ci-gate' and j['conclusion'] == 'success' for j in jobs):
        raise ValueError('missing successful ci-gate')
    for release in list_all_releases(client):
        other = release['tag_name']
        if other.startswith('sdk-v') and version(other[5:]) >= version(tag[5:]):
            raise ValueError(f'{other} already exists (including drafts); never replace or downgrade an SDK')


def metadata(read):
    sdk = tomllib.loads(read(SDK))['package']['version']
    version(sdk)
    if tomllib.loads(read(BUS))['package']['version'] != sdk:
        raise ValueError('hya-bus must mirror hya-bundle-sdk')
    locked = tomllib.loads(read('Cargo.lock'))['package']
    for name in ('hya-bus', 'hya-bundle-sdk'):
        if [p['version'] for p in locked if p['name'] == name and 'source' not in p] != [sdk]:
            raise ValueError(f'{name}: stale Cargo.lock')
    log = read(LOG)
    # Split at the next release heading; other '# ' lines, such as code comments, are notes.
    split = re.search(r'\n(?=# \d+\.\d+\.\d+ \((?:major|minor|patch)\)$)', log, re.M)
    entry, history = (log[:split.start()], log[split.end():]) if split else (log, '')
    heading, _, notes = entry.partition('\n')
    m = re.fullmatch(r'# ' + re.escape(sdk) + r' \((major|minor|patch)\)', heading)
    if not m or not notes.strip():
        raise ValueError(f'{LOG} needs # {sdk} (major|minor|patch) and release notes')
    return sdk, m[1], notes.strip(), history


def dependencies(read):
    """Compare SDK-reachable lock entries, not the host's release version."""
    ws = tomllib.loads(read('Cargo.toml'))['workspace']
    packages = tomllib.loads(read('Cargo.lock'))['package']
    by_name = {}
    for p in packages:
        by_name.setdefault(p['name'], []).append(p)
    pending = list(CRATES)
    seen = {}
    while pending:
        dep = pending.pop()
        name, *constraint = dep.split()
        for p in by_name.get(name, ()):
            key = (name, p['version'], p.get('source'))
            if key in seen or (constraint and constraint[0] != p['version']):
                continue
            seen[key] = p
            pending.extend(p.get('dependencies', []))
    keys = set()
    for crate in CRATES:
        manifest = tomllib.loads(read(f'crates/{crate}/Cargo.toml'))
        tables = ['dependencies', 'build-dependencies']
        # The client archive includes its standalone integration tests and
        # their workspace dependencies. Native archives strip dev-dependencies.
        if crate in ('hya-api', 'hya-proto-build', 'hya-protojson'):
            tables.append('dev-dependencies')
        for table in tables:
            for key, spec in manifest.get(table, {}).items():
                if isinstance(spec, dict) and spec.get('workspace'):
                    keys.add(key)
    inherited = {k: ws['dependencies'][k] for k in keys}
    package = {k: v for k, v in ws['package'].items() if k != 'version'}
    return seen, inherited, package, ws.get('lints'), ws.get('resolver')


def check_interfaces(old, new, kind):
    """SDK deprecation does not end the host's independent ABI grace period."""
    def rows(ledger):
        for interface in ledger['interfaces']:
            key = interface['id']
            yield (key, None), interface
            for method in interface.get('methods', []):
                yield (key, method['id']), method
    before, after = dict(rows(old)), dict(rows(new))
    if kind == 'patch' and before != after:
        raise ValueError('interface or deprecation changes require at least minor')
    for key, row in before.items():
        newer = after.get(key)
        if (not newer or newer['name'] != row['name'] or newer['revision'] < row['revision']
                or (newer.get('retired') and not row.get('retired'))
                or (row.get('deprecated_in') and row['deprecated_in'] != newer.get('deprecated_in'))):
            raise ValueError(f"{row['name']}: keep the existing API through this SDK major")


def gate(base, current, changed):
    sdk, kind, _, history = metadata(current)
    previous = tomllib.loads(base(SDK))['package']['version']
    relevant = {f for f in changed if f.startswith(INPUTS) or f in FILES}
    if not relevant and changed & {'Cargo.toml', 'Cargo.lock'}:
        if dependencies(base) != dependencies(current):
            relevant.add('workspace dependencies')
    if not relevant and previous == sdk:
        return 'unchanged'
    if previous == sdk:
        raise ValueError(f'SDK changes require a new version and changelog: {sorted(relevant)[:5]}')
    check_step(previous, sdk, kind)
    try:
        old_log = base(LOG)
    except FileNotFoundError:
        if (previous, sdk) != ('0.1.0', '1.0.0'):
            raise ValueError('missing previous SDK changelog') from None
        old_log = ''
    if history != old_log:
        raise ValueError('prepend exactly one SDK entry; preserve released history')
    if kind != 'major':
        if LEDGER in relevant:
            check_interfaces(json.loads(base(LEDGER)), json.loads(current(LEDGER)), kind)
        for f in relevant:
            if f.endswith(('.proto', '.h', '.rs')):
                # Existing ABI compatibility checks additionally validate field numbers and wire types.
                def declarations(text):
                    if not f.endswith('.rs'):  # Rust strings such as "src/**/*.rs" are not comments.
                        text = re.sub(r'//[^\n]*|/\*.*?\*/', ' ', text, flags=re.S)
                    return {s.strip() for line in text.splitlines() if (s := line.split('//')[0]).strip()}
                try:
                    old = declarations(base(f))
                except FileNotFoundError:
                    old = set()
                try:
                    new = declarations(current(f))
                except FileNotFoundError:
                    new = set()
                if f.endswith('.rs'):
                    if kind == 'patch' and any(re.match(r'pub\s|#\[deprecated', line) for line in old ^ new):
                        raise ValueError(f'{f}: public declarations and deprecations require at least minor')
                    continue  # cargo-semver-checks compares the compiled public Rust API.
                if kind == 'minor' and f.endswith('.proto'):
                    # The native drift gate owns descriptor compatibility. An additive
                    # method bumps the interface_revision option on the existing service.
                    # Deprecation is allowed, so compare fields without that option on either side.
                    undeprecated = re.compile(r'\s*\[\s*deprecated\s*=\s*true\s*\]'
                                              r'|\s*,\s*deprecated\s*=\s*true\b|\bdeprecated\s*=\s*true\s*,\s*')
                    old = {undeprecated.sub('', line) for line in old
                           if not line.startswith('option (hya.native.v3.interface_revision)')}
                    new = {undeprecated.sub('', line) for line in new}
                if old - new or (kind == 'patch' and new != old):
                    raise ValueError(f'{f}: incompatible {kind} protocol change')
    return kind


def check_base(ref):
    commit = git('rev-parse', '--verify', f'{ref}^{{commit}}').decode().strip()
    def prior(path):
        if not git('ls-tree', commit, '--', path):
            raise FileNotFoundError(path)
        return git('show', f'{commit}:{path}').decode()
    changed = set(git('diff', '--no-renames', '--name-only', '-z', commit, '--').decode().split('\0'))
    changed.update(git('ls-files', '-z', '--others', '--exclude-standard').decode().split('\0'))
    return gate(prior, lambda path: (ROOT / path).read_text(), changed)


def assets(sdk):
    for target in TARGETS:
        yield f'hya-abi-v3-sdk-{sdk}-{target}.tar.gz', 'native', target
        yield f'hya-sdk-tools-{sdk}-{target}.tar.gz', 'tools', target
    for component in ('client', 'tui'):
        yield f'hya-{component}-sdk-{sdk}.tar.gz', component, 'any'


def assemble(dist, sdk):
    rows = []
    if {p.name for p in dist.iterdir()} != {name for name, _, _ in assets(sdk)}:
        raise ValueError('missing or unexpected SDK assets')
    for name, component, target in assets(sdk):
        path = dist / name
        with tarfile.open(path, 'r:gz') as tar:
            if component == 'tools':
                required = ['hya', 'xtask']
                if target in ('x86_64-unknown-linux-gnu', 'aarch64-apple-darwin'):
                    suffix = 'dylib' if target.endswith('-apple-darwin') else 'so'
                    required += ['hya-app-tests', f'examples/libtest_v3_host_peer.{suffix}']
                for binary in required:
                    item = tar.getmember(binary)
                    if not item.isfile() or not item.size or not (item.mode & 0o111):
                        raise ValueError(f'{name}: invalid {binary}')
            else:
                native = component == 'native'
                key = 'abi-manifest.json' if native else 'sdk-manifest.json'
                info = json.load(tar.extractfile(key))
                if info['sdk_version'] != sdk:
                    raise ValueError(f'{name}: wrong SDK identity')
                if native:
                    if (info['target'] != target or info['abi_major'] != 3 or info['sdk_layout'] != 4
                            or not {'binary_driver', 'json_driver'} <= set(info['sdk_features'])):
                        raise ValueError(f'{name}: wrong SDK target, layout or capabilities')
                    for crate in ('hya-bus', 'hya-bundle-sdk'):
                        cargo = tomllib.loads(tar.extractfile(f'crates/{crate}/Cargo.toml').read().decode())
                        if cargo['package']['version'] != sdk:
                            raise ValueError(f'{name}: wrong {crate} version')
                elif info['component'] != component:
                    raise ValueError(f'{name}: wrong component')
        with path.open('rb') as stream:
            digest = hashlib.file_digest(stream, 'sha256').hexdigest()
        rows.append(dict(component=component, target=target, filename=name, sha256=digest))
    manifest = dist / 'sdk-manifest.json'
    manifest.write_text(json.dumps(dict(sdk_version=sdk, assets=rows), indent=2) + '\n')
    checksums = ''.join(f"{a['sha256']}  {a['filename']}\n" for a in rows)
    (dist / 'SHA256SUMS').write_text(checksums + f'{hashlib.sha256(manifest.read_bytes()).hexdigest()}  {manifest.name}\n')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--base')
    parser.add_argument('--tag')
    parser.add_argument('--dist', type=Path)
    parser.add_argument('--notes', type=Path)
    parser.add_argument('--check-publish', action='store_true')
    args = parser.parse_args()
    sdk, kind, notes, _ = metadata(lambda path: (ROOT / path).read_text())
    if args.base:
        kind = check_base(args.base)
    if args.tag is not None and args.tag != f'sdk-v{sdk}':
        raise ValueError(f'expected sdk-v{sdk}')
    if args.check_publish:
        if args.tag != os.environ['GITHUB_REF_NAME']:
            raise ValueError('SDK release must use the triggering tag')
        check_publish(client_from_env(), args.tag, os.environ['GITHUB_SHA'])
    if args.dist:
        assemble(args.dist, sdk)
    if args.notes:
        args.notes.write_text(notes + '\n')
    print(f'Hya SDK {sdk}: {kind}')
    if 'GITHUB_OUTPUT' in os.environ:
        with open(os.environ['GITHUB_OUTPUT'], 'a') as out:
            print(f'kind={kind}\nversion={sdk}', file=out)


if __name__ == '__main__':
    main()
