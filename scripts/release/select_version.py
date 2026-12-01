#!/usr/bin/env python3
"""Select the dispatch version while preserving Rust package syntax."""

import os
from pathlib import Path
import re
import sys

import signing

NUMBER = r'(0|[1-9][0-9]*)'
STABLE = re.compile(r'v' + NUMBER + r'\.' + NUMBER + r'\.' + NUMBER)


def select(requested, tags, run_id, read_tag, verify_tag):
    if requested and not STABLE.fullmatch(requested):
        raise ValueError('Expected a release version such as v1.1.0 without leading zeroes.')
    # A rerun after publication must keep the version checkpointed by this run,
    # even though the highest final tag has advanced in the meantime.
    owned = []
    for tag in tags:
        match = re.fullmatch(r'(v' + NUMBER + r'\.' + NUMBER + r'\.' + NUMBER + r')-rc\.[1-9][0-9]*', tag)
        if match and f'workflow-run: {run_id}' in read_tag(tag).splitlines():
            verify_tag(tag)
            owned.append(match[1])
    if len(owned) > 1:
        raise ValueError('Multiple RC checkpoints belong to this workflow run.')
    if owned:
        if requested and requested != owned[0]:
            raise ValueError('Requested version conflicts with this workflow run checkpoint.')
        return owned[0][1:]
    if requested:
        return requested[1:]
    versions = [tuple(map(int, match.groups())) for tag in tags
                if (match := STABLE.fullmatch(tag))]
    if not versions:
        raise ValueError('Cannot select the next patch: no stable root version tag exists.')
    major, minor, patch = max(versions)
    return f'{major}.{minor}.{patch + 1}'


def main():
    if os.environ.get('GITHUB_REF') != 'refs/heads/main':
        raise ValueError('Release workflow must be dispatched from main.')
    run_id = os.environ.get('GITHUB_RUN_ID', '')
    if not re.fullmatch(r'[1-9][0-9]*', run_id):
        raise ValueError('Expected a canonical workflow run ID.')
    version = select(os.environ.get('RELEASE_VERSION', ''),
                     signing.run(['git', 'tag', '--list']).splitlines(), run_id,
                     lambda tag: signing.run(['git', 'cat-file', '-p', tag]),
                     signing.verify_tag)
    for variable, line in [('GITHUB_OUTPUT', f'version={version}\n'),
                           ('GITHUB_ENV', f'RELEASE_VERSION={version}\n'),
                           ('GITHUB_STEP_SUMMARY', f'Selected release version: `v{version}`\n\n')]:
        with Path(os.environ[variable]).open('a') as output:
            output.write(line)
    print(f'Selected release version: v{version}')


if __name__ == '__main__':
    try:
        main()
    except (ValueError, KeyError, signing.SigningError) as error:
        print(str(error), file=sys.stderr)
        sys.exit(1)
