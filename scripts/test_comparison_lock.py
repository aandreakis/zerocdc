"""A second benchmark invocation must not relink an active comparison."""
from pathlib import Path
import os
import subprocess
import tempfile
import unittest


class ExclusiveFixtureTest(unittest.TestCase):
    def test_preexisting_lock_prevents_build_or_docker(self):
        script = Path("scripts/compare.sh").absolute()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            lock = root / ".local/compare.lock"
            lock.mkdir(parents=True)
            for command in ("cargo", "docker"):
                path = root / command
                path.write_text('#!/bin/sh\ntouch attempted\nexit 5\n')
                path.chmod(0o700)
            result = subprocess.run(["bash", script, "visibility", "profile"], cwd=root,
                                    env=dict(os.environ, PATH=tmp+os.pathsep+os.environ["PATH"]),
                                    capture_output=True, text=True)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("compare.lock", result.stderr)
            self.assertFalse((root / "attempted").exists())
            self.assertTrue(lock.is_dir())


if __name__ == "__main__":
    unittest.main()
