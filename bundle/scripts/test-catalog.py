"""Release metadata tests: synthetic bytes, no network or publication."""
import json
from pathlib import Path
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
import runpy
from advisories import render

from catalog import generate, REPO, TARGETS


class CatalogTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.dist = Path(tmp.name)
        self.profiles = {'default': ['hya/test', 'hya/resources']}
        self.pack('1.0.0')

    def pack(self, version):
        for target in TARGETS | {'any'}:
            native = target != 'any'
            name = 'test' if native else 'resources'
            filename = f'hya--{name}-{target}.hyabundle'
            row = dict(id='hya/' + name, version=version, filename=filename,
                       runtime_kind='native' if native else 'static', capabilities=[],
                       summary='', requires=['hya/resources'] if native else [], has_tui=False)
            if native:
                row.update(abi_version=3, subdir='builtin/test', crate_dir='native',
                           optional_interfaces=[dict(interface_id=16, min_revision=1)])
                sdk = f'hya-abi-v3-sdk-0.1.0-{target}.tar.gz'
                (self.dist / sdk).write_bytes(b'sdk')
                (self.dist / (sdk + '.sigstore.json')).write_bytes(b'proof')
            (self.dist / filename).write_bytes((filename + version).encode())
            (self.dist / (filename + '.sigstore.json')).write_bytes(b'proof')
            (self.dist / f'inventory-{target}.json').write_text(json.dumps([row]))

    def catalog(self, previous=None, tag='bundle-v1.0.0'):
        return generate(self.dist, self.profiles, tag, 'a' * 40, previous)

    def test_benchmark_extends_default(self):
        profiles = json.loads((Path(__file__).resolve().parents[1] / "profiles.json").read_bytes())
        self.assertNotIn("hya-extra/oneshot", profiles["default"])
        self.assertEqual(profiles["benchmark"], profiles["default"] + ["hya-extra/oneshot"])

    def test_history(self):
        first = self.catalog()
        next_release = self.catalog(first, 'bundle-v1.0.1')
        self.assertEqual(first['bundles'], next_release['bundles'])
        self.pack('1.0.1')
        updated = self.catalog(next_release, 'bundle-v1.1.0')
        self.assertEqual(updated['revision'], 3)
        self.assertEqual(updated['profiles']['default']['bundles'], ['hya/test@1.0.1', 'hya/resources@1.0.1'])
        new, old = updated['bundles']['hya/test']['versions']
        self.assertEqual(old, first['bundles']['hya/test']['versions'][0])
        self.assertEqual(new['source']['subdir'], 'bundle/builtin/test')
        self.assertEqual(set(new['sdk_urls']), TARGETS)
        for art in new['artifacts']:
            self.assertEqual(art['optional_interfaces'][0]['interface_id'], 16)
            self.assertEqual(art['download_url'], REPO + '/releases/download/bundle-v1.1.0/' + art['filename'])

    def test_hashline_is_historical_only(self):
        first = self.catalog()
        name = 'hya/hashline'
        self.assertNotIn(name, first['bundles'])
        # The first release imports history as a list of versions, without
        # index metadata. Subsequent releases inherit the previous manifest.
        old = first['bundles']['hya/test']['versions']
        first['bundles'][name] = dict(versions=old)
        second = self.catalog(first, 'bundle-v1.0.1')
        third = self.catalog(second, 'bundle-v1.0.2')
        for release in (second, third):
            self.assertEqual(release['bundles'][name]['versions'], old)
            entry, = [e for e in release['index']['bundles'] if e['id'] == name]
            self.assertEqual(entry['tags'], ['deprecated'])
            self.assertEqual(entry['latest_version'], old[0]['version'])
            self.assertEqual(set(entry['supported_targets']), TARGETS)
        self.profiles['default'].append(name)
        with self.assertRaisesRegex(ValueError, 'profile member'):
            self.catalog(third, 'bundle-v1.0.3')
        self.profiles['default'].pop()
        first['bundles']['hya/other'] = dict(versions=old)
        with self.assertRaisesRegex(ValueError, 'drop published'):
            self.catalog(first, 'bundle-v1.0.1')
        (self.dist / 'hya--hashline-aarch64-apple-darwin.hyabundle').touch()
        with self.assertRaisesRegex(ValueError, 'retired bundle'):
            self.catalog()

    def test_immutable(self):
        prev = self.catalog()
        with self.assertRaisesRegex(ValueError, 'must increase'):
            self.catalog(prev)
        (self.dist / 'hya--resources-any.hyabundle').write_bytes(b'other')
        with self.assertRaisesRegex(ValueError, 'changed bytes'):
            self.catalog(prev, 'bundle-v1.1.0')

    def test_missing_target_or_proof(self):
        (self.dist / 'hya--resources-any.hyabundle.sigstore.json').unlink()
        with self.assertRaisesRegex(ValueError, 'missing proof'):
            self.catalog()
        (self.dist / 'inventory-any.json').unlink()
        with self.assertRaisesRegex(ValueError, 'matrix'):
            self.catalog()

    def test_profile_and_tag(self):
        with self.assertRaisesRegex(ValueError, 'bundle-v'):
            self.catalog(tag='v1.2.3')
        self.profiles['default'].append('unknown/missing')
        with self.assertRaisesRegex(ValueError, 'profile member'):
            self.catalog()

    def test_advisory_refresh(self):
        entries = self.dist / 'advisory-entries.json'
        entries.write_text('[]')
        now = datetime.now(timezone.utc)
        render(self.dist, False, now)
        render(self.dist, True, now)
        with self.assertRaisesRegex(ValueError, 'refresh'):
            render(self.dist, True, now + timedelta(days=31))
        entries.write_text('[{}]')
        with self.assertRaisesRegex(ValueError, 'missing advisory'):
            render(self.dist, False, now)

    def test_history_staging(self):
        stage = runpy.run_path(str(Path(__file__).with_name('archive-history.py')))['stage']
        import hashlib
        source = self.dist / 'v0.2.3'
        source.mkdir()
        (source / 'test.hyabundle').write_bytes(b'test')
        (source / 'test.hyabundle.sigstore.json').write_bytes(b'proof')
        digest = hashlib.sha256(b'test').hexdigest()
        def prepare():
            art = dict(original_tag=source.name, filename='test.hyabundle', sha256=digest, size_bytes=4)
            return stage({'hya/test': [dict(version='0.2.3', artifacts=[art])]},
                         self.dist, self.dist / 'archive', 'bundle-v1.0.0')
        artifact = prepare()['hya/test'][0]['artifacts'][0]
        self.assertEqual(artifact['filename'], digest + '.hyabundle')
        self.assertTrue(artifact['download_url'].startswith(REPO + '/releases/download/bundle-v1.0.0/'))
        (source / 'test.hyabundle').write_bytes(b'bad!')
        with self.assertRaisesRegex(ValueError, 'corrupted archive'):
            prepare()


if __name__ == '__main__':
    unittest.main()
