import json
from pathlib import Path
import tempfile
import unittest

from live_release import digest, publish, resolve


class WebReleaseTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        self.folder = self.root / 'local-classpath'
        self.folder.mkdir()
        self.built = self.root / 'built.jar'
        self.built.write_bytes(b'job one')
        self.built_key = digest(self.built)
        self.base_key = self.install_base(b'base one')

    def install_base(self, data):
        p = self.folder / 'base.jar'
        p.write_bytes(data)
        key = digest(p)
        name = 'fast-slow-' + key + '.jar'
        p.rename(self.folder / name)
        (self.folder / 'release.json').write_text(json.dumps(dict(file=name, sha256=key)))
        return key

    def test_new_click_selects_new_release_and_inflight_change_is_rejected(self):
        first = publish(self.root, self.built, self.base_key)
        _, old, _ = resolve(self.root, expected=first, verify=True)
        self.built.write_bytes(b'job two')
        second = publish(self.root, self.built, self.base_key)
        version, entry, _ = resolve(self.root, verify=True)
        self.assertEqual(version, second)
        self.assertEqual(old.read_bytes(), b'job one')
        self.assertEqual(entry.read_bytes(), b'job two')
        with self.assertRaises(ValueError):
            resolve(self.root, expected=first, verify=True)

    def test_corrupt_release_cannot_start(self):
        publish(self.root, self.built, self.base_key)
        _, entry, base = resolve(self.root)
        for path in (base, entry):
            original = path.read_bytes()
            path.write_bytes(b'damaged')
            with self.assertRaises(ValueError):
                resolve(self.root, verify=True)
            path.write_bytes(original)

    def test_no_legacy_fallback(self):
        (self.root / 'qwen-warm').mkdir()
        (self.root / 'qwen-warm/entry.jar').write_bytes(b'legacy')
        with self.assertRaises(ValueError):
            resolve(self.root)
        publish(self.root, self.built, self.base_key)
        resolve(self.root)[1].unlink()
        with self.assertRaises(ValueError):
            resolve(self.root)

    def test_changed_deps_block_submission_and_publishing(self):
        publish(self.root, self.built, self.base_key)
        self.install_base(b'base two')
        with self.assertRaises(ValueError):
            resolve(self.root)
        with self.assertRaises(ValueError):
            publish(self.root, self.built, self.base_key)


if __name__ == '__main__':
    unittest.main()
