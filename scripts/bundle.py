"""Build a local source and evidence archive from a clean Git revision."""
import gzip
import hashlib
import io
import os
from pathlib import Path
import subprocess
import tarfile
import tempfile

from check_tla import JAR, SHA

EXCLUDE_PREFIXES = (
    "feedback/",
)


def should_include(name: str) -> bool:
    if name.endswith(".DS_Store") or name.startswith(EXCLUDE_PREFIXES):
        return False
    return True


def git(*args):
    return subprocess.check_output(["git", *args], text=True).strip()


def add(output, name, data, executable, epoch):
    info = tarfile.TarInfo("zerocdc/" + name)
    info.size = len(data)
    info.mode = 0o755 if executable else 0o644
    info.mtime = epoch
    output.addfile(info, io.BytesIO(data))


def pack(source, names, epoch, destination):
    lines = []
    with destination.open("xb") as raw:
        with gzip.GzipFile(filename="", fileobj=raw, mode="wb", mtime=epoch) as stream:
            with tarfile.open(fileobj=stream, mode="w|") as archive:
                for name in sorted(names):
                    path = source / name
                    data = path.read_bytes()
                    add(archive, name, data, path.stat().st_mode & 0o111, epoch)
                    lines.append(f"{hashlib.sha256(data).hexdigest()}  {name}\n")
                add(archive, "SHA256SUMS", "".join(lines).encode(), False, epoch)


def stage(source, revision, epoch):
    tree = subprocess.check_output(["git", "archive", "--format=tar", revision])
    names = []
    with tarfile.open(fileobj=io.BytesIO(tree)) as archive:
        for entry in archive:
            if entry.isdir() or not should_include(entry.name):
                continue
            path = Path(entry.name)
            if not entry.isfile() or path.is_absolute() or ".." in path.parts:
                raise ValueError(f"unexpected archive entry {entry.name}")
            dest = source / path
            dest.parent.mkdir(parents=True, exist_ok=True)
            dest.write_bytes(archive.extractfile(entry).read())
            dest.chmod(0o755 if entry.mode & 0o111 else 0o644)
            names.append(entry.name)
    env = dict(os.environ, SOURCE_DATE_EPOCH=str(epoch), FORCE_SOURCE_DATE="1",
               GIT_CEILING_DIRECTORIES=str(source.parent))
    for group in ("evidence", "papers"):
        subprocess.run(["bash", "scripts/verify.sh", group], cwd=source, env=env, check=True)
    extras = {
        "tools/tla2tools.jar": JAR.read_bytes(),
        "revision": (revision + "\n").encode(),
        "systems.pdf": (source / "paper/build/main.pdf").read_bytes(),
        "figures.pdf": (source / "figures/build/comparison.pdf").read_bytes(),
    }
    if hashlib.sha256(extras["tools/tla2tools.jar"]).hexdigest() != SHA:
        raise ValueError("incorrect TLC jar, run bash scripts/fetch_tools.sh")
    for filename, data in extras.items():
        name = "bundle_extras/" + filename
        path = source / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
        names.append(name)
    return names


def main():
    if not Path(".git").exists() or git("status", "--porcelain"):
        raise SystemExit("Build a bundle at the root of a clean Git checkout")
    revision = git("rev-parse", "HEAD")
    epoch = int(git("show", "-s", "--format=%ct", revision))
    dist = Path("dist")
    dist.mkdir(exist_ok=True)
    destination = dist / f"zerocdc-{revision[:12]}.tar.gz"
    with tempfile.TemporaryDirectory(dir=dist) as tmp:
        root = Path(tmp).resolve()
        tree = root / "tree"
        names = stage(tree, revision, epoch)
        temp = root / "draft.tar.gz"
        pack(tree, names, epoch, temp)
        digest = hashlib.sha256(temp.read_bytes()).hexdigest()
        temp.replace(destination)
        destination.with_suffix(".gz.sha256").write_text(f"{digest}  {destination.name}\n")
        print(digest, destination)


if __name__ == "__main__":
    main()
