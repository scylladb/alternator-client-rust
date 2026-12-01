#!/usr/bin/env python3
"""Compare public APIs using the published and current locked dependency graphs."""

import hashlib
import io
import json
import os
from pathlib import Path, PurePosixPath
import re
import shlex
import subprocess
import sys
import tarfile
import tempfile
import tomllib
from urllib.request import urlopen

NUMBER = r'(0|[1-9][0-9]*)'
STABLE = re.compile(NUMBER + r'\.' + NUMBER + r'\.' + NUMBER)
RUSTDOC_FLAGS = ['-Z', 'unstable-options', '--document-private-items',
                 '--document-hidden-items', '--output-format=json', '--cap-lints=allow']


def baseline_record(index_text, package, current_version=None):
    records = [json.loads(line) for line in index_text.splitlines() if line]
    if not records or any(r.get('name') != package for r in records):
        raise ValueError('Sparse index does not describe the requested package.')
    candidates = [r for r in records if not r.get('yanked') and STABLE.fullmatch(r.get('vers', ''))]
    if current_version is not None:
        ceiling = tuple(map(int, current_version.split('.')))
        candidates = [r for r in candidates if tuple(map(int, r['vers'].split('.'))) <= ceiling]
    if not candidates:
        raise ValueError('No non-yanked stable published baseline exists.')
    record = max(candidates, key=lambda r: tuple(map(int, r['vers'].split('.'))))
    if not re.fullmatch(r'[0-9a-f]{64}', record.get('cksum', '')):
        raise ValueError('Baseline registry checksum is missing or invalid.')
    return record


def extract_baseline(data, record, directory):
    if hashlib.sha256(data).hexdigest() != record['cksum']:
        raise ValueError('Published baseline archive does not match its registry checksum.')
    prefix = f"{record['name']}-{record['vers']}"
    with tarfile.open(fileobj=io.BytesIO(data), mode='r:gz') as archive:
        members = archive.getmembers()
        names = set()
        for member in members:
            path = PurePosixPath(member.name)
            if (path.is_absolute() or '..' in path.parts or not path.parts
                    or path.parts[0] != prefix or member.name in names
                    or not (member.isfile() or member.isdir())):
                raise ValueError('Unsafe or duplicate baseline archive member.')
            names.add(member.name)
        if sum(member.size for member in members) > 128 * 1024 * 1024:
            raise ValueError('Baseline archive exceeds the extraction limit.')
        archive.extractall(directory, members=members, filter='data')
    root = directory / prefix
    if not (root / 'Cargo.lock').is_file():
        raise ValueError('Published baseline has no historical Cargo.lock.')
    manifest = tomllib.loads((root / 'Cargo.toml').read_text())['package']
    if manifest['name'] != record['name'] or manifest['version'] != record['vers']:
        raise ValueError('Baseline manifest identity differs from the registry record.')
    return root


def compare(root, baseline, cargo, run=subprocess.run):
    env = {**os.environ, 'RUSTC_BOOTSTRAP': '1'}
    documents = []
    # cargo-semver-checks creates fresh placeholder projects and ignores source
    # lockfiles, including with --baseline-root. Supply locked rustdoc directly.
    for source, label in [(baseline, 'baseline'), (root, 'current')]:
        target = root / 'target' / f'semver-locked-{label}'
        run([*cargo, 'rustdoc', '--locked', '--lib', '--manifest-path', str(source / 'Cargo.toml'),
             '--target-dir', str(target), '--', *RUSTDOC_FLAGS], env=env, check=True)
        package = tomllib.loads((source / 'Cargo.toml').read_text())
        crate = package.get('lib', {}).get('name', package['package']['name'].replace('-', '_'))
        documents.append(target / 'doc' / f'{crate}.json')
    run([*cargo, 'semver-checks', 'check-release', '--baseline-rustdoc', str(documents[0]),
         '--current-rustdoc', str(documents[1])], check=True)


def main():
    if len(sys.argv) != 4 or not re.fullmatch(r'[a-z][a-z0-9_-]*', sys.argv[2]):
        raise ValueError('Usage: semver_check.py INDEX_FILE PACKAGE CARGO_COMMAND')
    current = tomllib.loads(Path('Cargo.toml').read_text())['package']['version']
    if not STABLE.fullmatch(current):
        raise ValueError('Current package must have a stable release version.')
    record = baseline_record(Path(sys.argv[1]).read_text(), sys.argv[2], current)
    url = f"https://static.crates.io/crates/{record['name']}/{record['name']}-{record['vers']}.crate"
    with urlopen(url, timeout=60) as response:
        data = response.read(32 * 1024 * 1024 + 1)
    if len(data) > 32 * 1024 * 1024:
        raise ValueError('Baseline archive exceeds the download limit.')
    with tempfile.TemporaryDirectory(prefix='semver-baseline-') as directory:
        baseline = extract_baseline(data, record, Path(directory))
        print(f"Checking against published {record['name']} {record['vers']} with its historical lockfile.", flush=True)
        compare(Path.cwd(), baseline, shlex.split(sys.argv[3]))


if __name__ == '__main__':
    try:
        main()
    except (ValueError, KeyError) as error:
        print(str(error), file=sys.stderr)
        sys.exit(1)
