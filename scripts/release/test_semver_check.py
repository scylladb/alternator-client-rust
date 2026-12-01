"""Fail closed on baseline corruption and retain the actual compatibility gate."""

import hashlib
import io
import json
from pathlib import Path
import tarfile
import tempfile
import unittest

from semver_check import baseline_record, compare, extract_baseline


class SemverBaselineTests(unittest.TestCase):
    def record(self, version='1.0.0', **extra):
        return {'name': 'example', 'vers': version, 'cksum': 'a' * 64, 'yanked': False, **extra}

    def test_highest_stable_non_yanked_numeric_version(self):
        records = [self.record(v, yanked=y) for v, y in
                   [('1.0.9', False), ('1.0.10', False), ('2.0.0', True), ('3.0.0-rc.1', False)]]
        self.assertEqual(baseline_record('\n'.join(map(json.dumps, records)), 'example')['vers'], '1.0.10')

    def test_baseline_does_not_exceed_current_package_version(self):
        records = [self.record(v) for v in ['1.0.0', '1.0.1']]
        self.assertEqual(baseline_record('\n'.join(map(json.dumps, records)), 'example', '1.0.0')['vers'], '1.0.0')

    def test_invalid_missing_or_unrelated_baseline_fails_closed(self):
        for text in ['', json.dumps(self.record(name='other')), json.dumps(self.record(yanked=True)),
                     json.dumps(self.record(cksum='invalid'))]:
            with self.subTest(text=text), self.assertRaises(ValueError):
                baseline_record(text, 'example')

    def archive(self, path='example-1.0.0/Cargo.lock'):
        output = io.BytesIO()
        with tarfile.open(fileobj=output, mode='w:gz') as archive:
            for name, data in [(path, b'version = 4\n'),
                               ('example-1.0.0/Cargo.toml', b'[package]\nname="example"\nversion="1.0.0"\n')]:
                member = tarfile.TarInfo(name); member.size = len(data)
                archive.addfile(member, io.BytesIO(data))
        return output.getvalue()

    def test_archive_checksum_and_traversal_are_rejected(self):
        with tempfile.TemporaryDirectory() as temp:
            data = self.archive()
            with self.assertRaisesRegex(ValueError, 'checksum'):
                extract_baseline(data, self.record(), Path(temp))
            data = self.archive('../outside')
            with self.assertRaisesRegex(ValueError, 'Unsafe'):
                extract_baseline(data, self.record(cksum=hashlib.sha256(data).hexdigest()), Path(temp))

    def test_valid_baseline_keeps_historical_lockfile(self):
        data = self.archive()
        with tempfile.TemporaryDirectory() as temp:
            root = extract_baseline(data, self.record(cksum=hashlib.sha256(data).hexdigest()), Path(temp))
            self.assertEqual((root / 'Cargo.lock').read_text(), 'version = 4\n')

    def test_both_rustdocs_use_locked_graphs_and_real_semver_comparison(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp); baseline = root / 'baseline'; baseline.mkdir()
            for source in (root, baseline):
                (source / 'Cargo.toml').write_text('[package]\nname="example"\nversion="1.0.0"\n')
            calls = []
            compare(root, baseline, ['cargo', '+1.94.1'], lambda args, **kw: calls.append((args, kw)))
            self.assertEqual(len(calls), 3)
            for args, kwargs in calls[:2]:
                self.assertIn('--locked', args)
                self.assertEqual(kwargs['env']['RUSTC_BOOTSTRAP'], '1')
                self.assertTrue(kwargs['check'])
            self.assertIn('--baseline-rustdoc', calls[-1][0])
            self.assertIn('--current-rustdoc', calls[-1][0])
            self.assertTrue(calls[-1][1]['check'])


if __name__ == '__main__':
    unittest.main()
