import hashlib
import io
import json
import re
from pathlib import Path
import tarfile
import tempfile
import unittest
from unittest.mock import Mock, patch

import sdk_release as sdk


def snapshot(version, kind='minor', history=''):
    package = f'[package]\nversion="{version}"\n'
    lock = ''.join(f'[[package]]\nname="{name}"\nversion="{version}"\n'
                   for name in ('hya-bus', 'hya-bundle-sdk'))
    return {sdk.BUS: package, sdk.SDK: package, 'Cargo.lock': lock,
            sdk.LOG: f'# {version} ({kind})\n\nChange and migration notes.\n\n{history}'}


class SdkGate(unittest.TestCase):
    def setUp(self):
        self.base = snapshot('1.2.3')
        self.base['crates/hya-bus/src/lib.rs'] = 'pub fn send() {}'

    def test_steps(self):
        for kind, version in [('major', '2.0.0'), ('minor', '1.3.0'), ('patch', '1.2.4')]:
            after = self.base | snapshot(version, kind, self.base[sdk.LOG])
            self.assertEqual(sdk.gate(self.base.__getitem__, after.__getitem__, set(after)), kind)
            for wrong in ('1.2.3', '1.2.5', '1.3.1', '01.3.0', '1.3.0-rc.1', '2.1.0'):
                with self.assertRaises(ValueError):
                    sdk.check_step('1.2.3', wrong, kind)

    def test_change_scope_and_history(self):
        read = self.base.__getitem__
        self.assertEqual(sdk.gate(read, read, {'versions.toml', 'CHANGELOG.md'}), 'unchanged')
        for path in ['packages/hya-tui-sdk/src/index.ts', 'proto/hya/v2/rpc.proto',
                     'crates/hya-proto-build/src/lib.rs', 'crates/hya-bus/tests/a.rs',
                     'crates/xtask/src/package_abi_v3_sdk.rs', sdk.LOG]:
            with self.assertRaisesRegex(ValueError, 'require a new version'):
                sdk.gate(read, read, {path})
        after = snapshot('1.3.0')
        with self.assertRaisesRegex(ValueError, 'history'):
            sdk.gate(read, after.__getitem__, set(after))
        for file in [sdk.BUS, 'Cargo.lock', sdk.LOG]:
            with self.assertRaises(ValueError):
                sdk.metadata((after | {file: read(file)}).__getitem__)

    def test_code_comments_stay_in_the_entry(self):
        notes = 'Migration:\n\n```toml\n# Cargo.toml\nhya-bus = "1.3"\n```'
        after = self.base | snapshot('1.3.0', 'minor', self.base[sdk.LOG])
        after[sdk.LOG] = f'# 1.3.0 (minor)\n\n{notes}\n\n{self.base[sdk.LOG]}'
        self.assertEqual(sdk.metadata(after.__getitem__)[2:], (notes, self.base[sdk.LOG]))
        self.assertEqual(sdk.gate(self.base.__getitem__, after.__getitem__, set(after)), 'minor')

    def test_dependency_changes(self):
        def read(path):
            return (sdk.ROOT / path).read_text()
        def host_only(path):
            return read(path).replace('[workspace.package]\nversion = "', '[workspace.package]\nversion = "9')
        self.assertEqual(sdk.gate(read, host_only, {'Cargo.toml'}), 'unchanged')
        def shared(path):
            return read(path).replace('name = "serde_json"', 'name = "different"') if path == 'Cargo.lock' else read(path)
        with self.assertRaisesRegex(ValueError, 'workspace dependencies'):
            sdk.gate(read, shared, {'Cargo.lock'})

        def client_test_dependency(path):
            if path == 'Cargo.toml':
                return re.sub(r'(?m)^axum = .*$', 'axum = "0.7"', read(path))
            return read(path)
        with self.assertRaisesRegex(ValueError, 'workspace dependencies'):
            sdk.gate(read, client_test_dependency, {'Cargo.toml'})

    def test_no_patch_api_change(self):
        path = 'crates/hya-bus/src/lib.rs'
        after = self.base | snapshot('1.2.4', 'patch', self.base[sdk.LOG])
        for text in ['pub fn receive() {}', '#[deprecated]\npub fn send() {}']:
            after[path] = text
            with self.assertRaisesRegex(ValueError, 'at least minor'):
                sdk.gate(self.base.__getitem__, after.__getitem__, set(after))

    def test_patch_allows_block_comment_edits(self):
        path = 'crates/hya-native-v3-wire/include/hya_bundle.h'
        before = self.base | {path: '/**\n * Sends one frame.\n */\nint send(void); /* v1 */\n'}
        after = snapshot('1.2.4', 'patch', before[sdk.LOG])
        after[path] = '/**\n * Sends exactly one frame.\n * // not code\n */\nint send(void); /* v2 */\n'
        self.assertEqual(sdk.gate(before.__getitem__, after.__getitem__, {path}), 'patch')
        after[path] = '/**\n * Sends one frame.\n */\nint send(int flags);\n'
        with self.assertRaisesRegex(ValueError, 'incompatible patch'):
            sdk.gate(before.__getitem__, after.__getitem__, {path})

    def test_minor_can_add_and_deprecate_but_not_remove(self):
        send = dict(id=1, name='Send', revision=1)
        receive = dict(id=2, name='Receive', revision=2)
        def ledger(*rows):
            return dict(interfaces=[dict(id=16, name='Directory', revision=2, methods=rows)])
        old = ledger(send)
        new = ledger(dict(send, deprecated_in='1.3.0'), receive)
        sdk.check_interfaces(old, new, 'minor')
        with self.assertRaises(ValueError):
            sdk.check_interfaces(old, new, 'patch')
        for broken in [ledger(receive), ledger(dict(send, retired=True)), ledger(dict(send, name='Replace'))]:
            with self.assertRaises(ValueError):
                sdk.check_interfaces(old, broken, 'minor')

    def test_minor_keeps_deprecated_proto_fields(self):
        path = 'proto/hya/v2/rpc.proto'
        fields = ['  string foo = 1;\n', '  string foo = 1 [deprecated = true];\n',
                  '  string foo = 1 [deprecated = true];\n  string bar = 2;\n', '  string bar = 2;\n']
        releases = [self.base | {path: f'message M {{\n{fields[0]}}}\n'}]
        for version, body in [('1.3.0', fields[1]), ('1.4.0', fields[2]), ('1.5.0', fields[3])]:
            before = releases[-1]
            releases.append(snapshot(version, 'minor', before[sdk.LOG]) | {path: f'message M {{\n{body}}}\n'})
        for before, after in zip(releases[:2], releases[1:3]):
            self.assertEqual(sdk.gate(before.__getitem__, after.__getitem__, {path}), 'minor')
        with self.assertRaisesRegex(ValueError, 'incompatible minor'):
            sdk.gate(releases[2].__getitem__, releases[3].__getitem__, {path})
        before = self.base | {path: 'message M {\n  string foo = 1 [json_name = "f", ctype = CORD];\n}\n'}
        for options in ['json_name = "f", ctype = CORD, deprecated = true', 'deprecated = true, json_name = "f", ctype = CORD',
                        'json_name = "f", deprecated = true, ctype = CORD']:
            after = snapshot('1.3.0', 'minor', before[sdk.LOG]) | {path: f'message M {{\n  string foo = 1 [{options}];\n}}\n'}
            self.assertEqual(sdk.gate(before.__getitem__, after.__getitem__, {path}), 'minor')

    @patch('sdk_release.verify_live_tag_sha')
    def test_immutable_independent_tag(self, verify):
        client = Mock()
        def check(releases, status='success'):
            client.get.side_effect = [{'status': 'identical'}, {'workflow_runs': [{'id': 1, 'conclusion': 'success'}]},
                                      {'jobs': [{'name': 'ci-gate', 'conclusion': status}]}, releases]
            sdk.check_publish(client, 'sdk-v1.0.0', 'abc')
        check([{'tag_name': 'v99.0.0'}])
        verify.assert_called_once_with(client, 'sdk-v1.0.0', 'abc')
        for tag in ('sdk-v1.0.0', 'sdk-v1.1.0'):
            with self.assertRaises(ValueError):
                check([{'tag_name': tag}])
        with self.assertRaises(ValueError):
            check([], 'failure')

    def test_distribution(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            with self.assertRaises(ValueError):
                sdk.assemble(root, '1.0.0')
            for name, component, target in sdk.assets('1.0.0'):
                with tarfile.open(root / name, 'w:gz') as tar:
                    def entry(path, data):
                        info = tarfile.TarInfo(path)
                        info.size = len(data)
                        info.mode = 0o755
                        tar.addfile(info, io.BytesIO(data))
                    if component == 'tools':
                        suffix = 'dylib' if target == 'aarch64-apple-darwin' else 'so'
                        for path in ['xtask', 'hya', 'hya-app-tests', f'examples/libtest_v3_host_peer.{suffix}']:
                            entry(path, b'test')
                    elif component == 'native':
                        for crate in ['hya-bus', 'hya-bundle-sdk']:
                            entry(f'crates/{crate}/Cargo.toml', b'[package]\nversion="1.0.0"')
                        entry('abi-manifest.json', json.dumps(dict(abi_major=3, sdk_layout=4,
                              sdk_features=['binary_driver', 'json_driver'], sdk_version='1.0.0', target=target)).encode())
                    else:
                        entry('sdk-manifest.json', json.dumps(dict(component=component, sdk_version='1.0.0')).encode())
            sdk.assemble(root, '1.0.0')
            manifest = json.loads((root / 'sdk-manifest.json').read_text())
            self.assertEqual(len(manifest['assets']), 8)
            self.assertEqual(len((root / 'SHA256SUMS').read_text().splitlines()), 9)
            for asset in manifest['assets']:
                self.assertEqual(asset['sha256'], hashlib.sha256((root / asset['filename']).read_bytes()).hexdigest())
