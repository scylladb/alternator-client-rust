#!/usr/bin/env python3
"""Capture bounded release output in memory and retain only redacted logs."""

import base64
import json
import os
from pathlib import Path
import selectors
import shlex
import signal
import subprocess
import sys
from urllib.parse import quote

MAX_STREAM_BYTES = 8 * 1024 * 1024


def secret_forms(env):
    forms = set()
    for name, value in env.items():
        if not value or not any(word in name for word in ('TOKEN', 'PASSPHRASE', 'PRIVATE_KEY')):
            continue
        if name.endswith('_FILE'):
            value = Path(value).read_text().rstrip('\n')
        pieces = [value]
        if '\n' in value:
            pieces.extend(line for line in value.splitlines() if len(line) >= 16)
            pieces.append(''.join(line for line in value.splitlines()
                                  if line and not line.startswith('-') and ':' not in line))
        for piece in pieces:
            if piece:
                forms.update(text.encode() for text in (piece, json.dumps(piece)[1:-1],
                             quote(piece, safe=''), shlex.quote(piece), piece.replace('\n', '\r\n')))
                forms.add(base64.b64encode(piece.encode()))
    return sorted(forms, key=len, reverse=True)


def sanitize(data, forms):
    for value in forms:
        data = data.replace(value, b'[REDACTED]')
    return data


def capture(command, env, limit=MAX_STREAM_BYTES):
    forms = secret_forms(env)
    streams = {'stdout': bytearray(), 'stderr': bytearray()}
    process = subprocess.Popen(command, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                               start_new_session=True)
    def terminate(signum, _frame):
        raise InterruptedError(f'Release command interrupted by signal {signum}; output discarded.')
    previous = {s: signal.signal(s, terminate) for s in (signal.SIGTERM, signal.SIGINT)}
    try:
        with selectors.DefaultSelector() as selector:
            for name in streams:
                selector.register(getattr(process, name), selectors.EVENT_READ, name)
            while selector.get_map():
                for key, _ in selector.select(timeout=0.1):
                    chunk = os.read(key.fd, 65536)
                    if not chunk:
                        selector.unregister(key.fileobj)
                        continue
                    if len(streams[key.data]) + len(chunk) > limit:
                        raise ValueError('Release output exceeded its memory limit; output discarded.')
                    streams[key.data].extend(chunk)
                if process.poll() is not None and selector.get_map():
                    # No descendant may keep the command's pipes open indefinitely.
                    try:
                        os.killpg(process.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
        status = process.wait()
        return status if status >= 0 else 128 - status, {
            name: sanitize(bytes(value), forms) for name, value in streams.items()}
    finally:
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        process.wait()
        process.stdout.close()
        process.stderr.close()
        for signum, handler in previous.items():
            signal.signal(signum, handler)


def main():
    if len(sys.argv) < 3 or not all(c.isalnum() or c in '-_' for c in sys.argv[1]):
        raise ValueError('Expected a log name and command.')
    status, streams = capture(sys.argv[2:], dict(os.environ))
    directory = Path(os.environ['RELEASE_LOG_DIR'])
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    for name, data in streams.items():
        path = directory / f'{sys.argv[1]}-{name}.log'
        with open(path, 'xb', opener=lambda path, flags: os.open(path, flags, 0o600)) as output:
            output.write(data)
        getattr(sys, name).buffer.write(data)
    return status


if __name__ == '__main__':
    try:
        sys.exit(main())
    except Exception:
        print('Release log capture failed; incomplete output withheld.', file=sys.stderr)
        sys.exit(1)
