"""Run an isolated signed install and optional Bot cache test. Never publish test proofs."""
import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile

from catalog import ROOT

SIGNER = r'''
#[allow(dead_code)] mod sigstore_fixture;
use sigstore_fixture::{FixtureSigner, BUNDLE_CLAIMS};
fn main() -> std::io::Result<()> {
    let signer = FixtureSigner::new();
    std::fs::write("root.json", signer.root())?;
    let mut release = BUNDLE_CLAIMS;
    release[2].1 = "https://github.com/chrono-foundry/hya";
    release[3].1 = "https://github.com/chrono-foundry/hya/.github/workflows/release-bundle.yml@refs/tags/bundle-v1.0.0";
    release[4].1 = "refs/tags/bundle-v1.0.0";
    let mut feed = release;
    feed[3].1 = "https://github.com/chrono-foundry/hya/.github/workflows/bundle-advisories.yml@refs/tags/advisories-v1";
    feed[4].1 = "refs/tags/advisories-v1";
    for file in std::env::args().skip(1) {
        let claims = if file == "advisories.json" { feed } else { release };
        let proof = signer.sign_fixture(&std::fs::read(&file)?, claims, true);
        std::fs::write(format!("{file}.sigstore.json"), proof)?;
    }
    Ok(())
}
'''


def exercise(tmp, args):
    hya = args.hya.resolve()
    env = {k: v for k, v in os.environ.items() if not k.startswith('HYA_')}
    url = (tmp / 'registry.json').as_uri()
    env.update(HYA_HOME=str(tmp / 'home'), HYA_REGISTRY_URL=url, HYA_SIGSTORE_TRUSTED_ROOT=str(tmp / 'root.json'),
               PATH=str(hya.parent) + os.pathsep + env['PATH'], HYA_DISABLE_LOCAL_DISCOVERY='1', HYA_DISABLE_MODELS_FETCH='1')
    data = json.loads((args.dist / 'registry.json').read_bytes())
    data.update(advisories_url='advisories.json', release={'tag': 'bundle-v1.0.0', 'commit': 'a'*40})
    (tmp / 'advisories.json').write_text(json.dumps(dict(schema_version=1, generated_at=datetime.now(timezone.utc).isoformat(), advisories=[])))
    files = ['registry.json', 'advisories.json']
    for entry in data['index']['bundles']:
        entry['trust_tier'] = 'official'
        manifest = data['bundles'][entry['id']]
        manifest['trust_tier'] = 'official'
        for release in manifest['versions']:
            for a in release['artifacts']:
                name = a['filename']
                shutil.copyfile(args.dist / name, tmp / name)
                a['sigstore_bundle_url'] = name + '.sigstore.json'
                files.append(name)
    if args.bot:
        bot = tmp / 'bot'
        (bot / 'scripts').mkdir(parents=True)
        (bot / 'bundle').mkdir()
        for name in ['scripts/fetch-prereqs', 'scripts/install-prereqs', 'bundle/bundle.yaml']:
            shutil.copy2(args.bot / name, bot / name)
        pins = subprocess.check_output([bot / 'scripts/fetch-prereqs', '--pins'], env=env, text=True).splitlines()
        for pin in pins:
            name, version = pin.split('@')
            manifest = data['bundles'][name]
            target = manifest['versions'][0]['artifacts'][0]['target']
            old = json.loads((ROOT / 'history.lock.json').read_bytes())[name]
            rel, = [r for r in old if r['version'] == version]
            art, = [a for a in rel['artifacts'] if a['target'] == target]
            file = name.replace('/', '--') + '-' + version + '.hyabundle'
            shutil.copyfile(args.cache / target / file, tmp / file)
            if hashlib.sha256((tmp / file).read_bytes()).hexdigest() != art['sha256']:
                raise ValueError(f'{pin}: archive not identical to published bytes')
            art.update(filename=file, download_url=file, sigstore_bundle_url=file + '.sigstore.json')
            rel.update(artifacts=[art]); rel.pop('source', None)
            manifest['versions'].append(rel)
            files.append(file)
    (tmp / 'registry.json').write_text(json.dumps(data))
    (tmp / 'src').mkdir()
    shutil.copyfile(ROOT.parent / 'tests/fixtures/sigstore.rs', tmp / 'src/sigstore_fixture.rs')
    (tmp / 'src/main.rs').write_text(SIGNER)
    (tmp / 'Cargo.toml').write_text('''[workspace]
[package]
name="snapshot-test-signer"
version="0.0.0"
edition="2024"
[dependencies]
base64="0.22"
hex="0.4"
rcgen="0.13.2"
ring="0.17"
serde_json="1"
serde_json_canonicalizer="0.4"
sha2="0.10"
x509-cert="0.2"
''')
    shutil.copyfile(ROOT.parent / 'Cargo.lock', tmp / 'Cargo.lock')
    subprocess.run(['cargo', 'run', '--quiet', '--', *files], cwd=tmp, env=env, check=True)
    def cli(*cmd):
        return subprocess.check_output([hya, 'bundle', *cmd], cwd=tmp, env=env, text=True)
    result = cli('install', '--profile', args.profile, '--require-official', '-y')
    expected = sorted(data['profiles'][args.profile]['bundles'])
    actual = sorted(r['name']+'@'+r['version'] for r in json.loads(cli('list', '--json')))
    if expected != actual or result.count('trust_tier=official') != len(expected):
        raise ValueError(result)
    print(f'{len(expected)} official fixture packages installed', flush=True)
    if args.bot:
        env.update(HYA_HOME=str(tmp / 'bot-home'), HYA_BOT_PREREQ_REGISTRY=url)
        subprocess.run([bot / 'scripts/fetch-prereqs'], cwd=bot, env=env, check=True)
        (tmp / 'registry.json').rename(tmp / 'unavailable.json')
        subprocess.run([bot / 'scripts/install-prereqs'], cwd=bot, env=env, check=True)
        actual = sorted(r['name']+'@'+r['version'] for r in json.loads(cli('list', '--json')))
        if sorted(pins) != actual:
            raise ValueError(actual)
        print('Bot offline pins:', actual)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('hya', type=Path)
    parser.add_argument('dist', type=Path)
    parser.add_argument('--profile', default='default')
    parser.add_argument('--bot', type=Path)
    parser.add_argument('--cache', type=Path)
    args = parser.parse_args()
    if args.bot and not args.cache:
        parser.error('--bot requires --cache')
    with tempfile.TemporaryDirectory(prefix='signed-snapshot-') as scratch:
        exercise(Path(scratch), args)
