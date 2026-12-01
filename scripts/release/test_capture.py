"""Bounded output, exit status, and credential redaction tests."""

import base64
import os
import sys
import unittest

from capture import capture


class CaptureTests(unittest.TestCase):
    def test_credentials_are_redacted_from_both_streams(self):
        env = {**os.environ, 'GH_TOKEN': 'private-token-123', 'CARGO_REGISTRY_TOKEN': 'registry-token-xyz'}
        command = [sys.executable, '-c',
                   'import os,sys,base64; print(os.environ["GH_TOKEN"]); '
                   'print(base64.b64encode(os.environ["CARGO_REGISTRY_TOKEN"].encode()).decode(),file=sys.stderr)']
        status, streams = capture(command, env)
        self.assertEqual(status, 0)
        self.assertEqual(streams, {'stdout': b'[REDACTED]\n', 'stderr': b'[REDACTED]\n'})

    def test_failed_command_status_is_preserved(self):
        status, streams = capture([sys.executable, '-c', 'print("failed"); raise SystemExit(23)'], dict(os.environ))
        self.assertEqual(status, 23)
        self.assertEqual(streams['stdout'], b'failed\n')

    def test_excessive_output_is_discarded(self):
        with self.assertRaisesRegex(ValueError, 'memory limit'):
            capture([sys.executable, '-c', 'print("x"*1024)'], dict(os.environ), limit=100)

    def test_descendant_cannot_keep_output_pipe_open(self):
        status, _ = capture([sys.executable, '-c',
                            'import subprocess; subprocess.Popen(["sleep", "60"]); print("done")'], dict(os.environ))
        self.assertEqual(status, 0)


if __name__ == '__main__':
    unittest.main()
