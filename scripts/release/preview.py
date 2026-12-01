#!/usr/bin/env python3
"""Prepare version and changelog edits without creating commits, tags or releases."""

from datetime import datetime, timezone
import os
from pathlib import Path

from prepare_release import bump_files

if __name__ == '__main__':
    bump_files(Path.cwd(), os.environ['RELEASE_VERSION'], datetime.now(timezone.utc).date().isoformat())
    with Path(os.environ['GITHUB_STEP_SUMMARY']).open('a') as output:
        output.write('Unsigned release preview prepared. No commits, tags, or packages were published.\n')
