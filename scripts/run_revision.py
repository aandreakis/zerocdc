"""Identify a local checkout or a verified unpacked source bundle."""
from hashlib import sha256
from pathlib import Path
import re
import subprocess


def provenance():
    if Path(".git").exists():
        def git(*args):
            return subprocess.check_output(["git", *args], text=True).strip()

        return {"revision": git("rev-parse", "HEAD"),
                "dirty": bool(git("status", "--porcelain"))}
    revision = Path("bundle_extras/revision").read_text().strip()
    if not re.fullmatch(r"[a-f0-9]{40}", revision):
        raise ValueError("expected an archived Git revision")
    manifest = Path("SHA256SUMS").read_text().splitlines()
    if not manifest:
        raise ValueError("empty bundle manifest")
    dirty = False
    for line in manifest:
        digest, filename = line.split("  ", 1)
        file = Path(filename)
        if not re.fullmatch(r"[a-f0-9]{64}", digest) or file.is_absolute() or ".." in file.parts:
            raise ValueError("invalid archive entry")
        if not file.is_file() or sha256(file.read_bytes()).hexdigest() != digest:
            dirty = True
    return {"revision": revision, "dirty": dirty}
