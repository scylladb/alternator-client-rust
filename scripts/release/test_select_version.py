"""Version selection and immutable rerun checkpoint regression tests."""

import unittest

from select_version import select


class VersionSelectionTests(unittest.TestCase):
    def pick(self, requested='', tags=(), notes=None):
        self.verified = []
        return select(requested, tags, '42', lambda tag: (notes or {}).get(tag, ''), self.verified.append)

    def test_default_uses_numeric_latest_stable_tag(self):
        self.assertEqual(self.pick(tags=['v1.2.9', 'v1.2.10', 'v1.3.0-rc.1', 'module/v9.0.0']), '1.2.11')

    def test_explicit_version_normalizes_only_the_tag_prefix(self):
        self.assertEqual(self.pick('v2.3.4'), '2.3.4')
        for value in ['2.3.4', 'v01.2.3', 'v1.0.0-rc.1', 'v1.2.3\n', '$(id)']:
            with self.subTest(value=value), self.assertRaises(ValueError):
                self.pick(value)

    def test_missing_stable_tag_requires_explicit_input(self):
        with self.assertRaisesRegex(ValueError, 'no stable'):
            self.pick(tags=['v1.0.0-rc.1'])

    def test_rerun_after_final_publication_keeps_its_signed_checkpoint(self):
        tag = 'v1.2.11-rc.1'
        self.assertEqual(self.pick(tags=['v1.2.11', 'v1.2.12', tag],
                                   notes={tag: 'workflow-run: 42\n'}), '1.2.11')
        self.assertEqual(self.verified, [tag])

    def test_other_runs_are_ignored_and_conflicting_input_is_rejected(self):
        tag = 'v1.2.11-rc.1'
        self.assertEqual(self.pick(tags=['v1.2.11', tag], notes={tag: 'workflow-run: 43'}), '1.2.12')
        with self.assertRaisesRegex(ValueError, 'conflicts'):
            self.pick('v2.0.0', tags=[tag], notes={tag: 'workflow-run: 42'})

    def test_unsigned_checkpoint_fails_closed(self):
        def reject(_):
            raise ValueError('bad signature')
        with self.assertRaisesRegex(ValueError, 'bad signature'):
            select('', ['v1.0.0-rc.1'], '42', lambda _: 'workflow-run: 42', reject)


if __name__ == '__main__':
    unittest.main()
