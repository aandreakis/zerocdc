"""The local draft has one root, stable metadata and relative digests."""
from contextlib import chdir
import hashlib
from pathlib import Path
import tarfile
import tempfile
import unittest

from bundle import pack, should_include
from check_tla import check_trace
from run_revision import provenance


class BundleTest(unittest.TestCase):
    def test_revision_survives_extraction_and_detects_changed_inputs(self):
        with tempfile.TemporaryDirectory() as directory, chdir(directory):
            Path("bundle_extras").mkdir()
            revision = "a" * 40
            Path("bundle_extras/revision").write_text(revision + "\n")
            Path("reader").write_bytes(b"contents")
            digest = hashlib.sha256(b"contents").hexdigest()
            Path("SHA256SUMS").write_text(f"{digest}  reader\n")
            self.assertEqual(provenance(), {"revision": revision, "dirty": False})
            Path("reader").write_bytes(b"edited")
            self.assertEqual(provenance(), {"revision": revision, "dirty": True})
            Path("SHA256SUMS").write_text(f"{digest}  ../reader\n")
            with self.assertRaisesRegex(ValueError, "invalid archive entry"):
                provenance()

    def test_trace_check_does_not_rewrite_stale_fixtures(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "seed.json"
            states = [{"pc": 0}, {"pc": 1}]
            with self.assertRaises(SystemExit):
                check_trace(path, states, refresh=False)
            self.assertFalse(path.exists())
            check_trace(path, states, refresh=True)
            check_trace(path, states, refresh=False)
            recorded = path.read_bytes()
            with self.assertRaises(SystemExit):
                check_trace(path, states[:-1], refresh=False)
            self.assertEqual(path.read_bytes(), recorded)

    def test_manifest(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "script").write_bytes(b"example\n")
            (root / "script").chmod(0o755)
            (root / "notes").write_bytes(b"other")
            for name, files in (("first", ["script", "notes"]), ("second", ["notes", "script"])):
                pack(root, files, 1234, root / name)
            self.assertEqual((root / "first").read_bytes(), (root / "second").read_bytes())
            with tarfile.open(root / "first") as archive:
                self.assertEqual(archive.getnames(),
                                 ["zerocdc/notes", "zerocdc/script", "zerocdc/SHA256SUMS"])
                self.assertEqual(archive.getmember("zerocdc/script").mode, 0o755)
                self.assertEqual(archive.getmember("zerocdc/notes").mtime, 1234)
                lines = archive.extractfile("zerocdc/SHA256SUMS").read().decode().splitlines()
                self.assertEqual(len(lines), 2)
                for line in lines:
                    digest, path = line.split("  ")
                    data = archive.extractfile("zerocdc/" + path).read()
                    self.assertEqual(hashlib.sha256(data).hexdigest(), digest)

    def test_filter_policy(self):
        self.assertTrue(should_include("README.md"))
        self.assertTrue(should_include("crates/zerocdc/src/lib.rs"))
        self.assertFalse(should_include("feedback/phase-e-audit-2026-12-04.md"))
        self.assertFalse(should_include("paper/.DS_Store"))


if __name__ == "__main__":
    unittest.main()
