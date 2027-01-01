"""Build a deterministic, self-verifying arXiv AutoTeX archive for paper/."""
import argparse
import gzip
import hashlib
import io
import os
from pathlib import Path
import re
import shutil
import subprocess
import tarfile
import tempfile

DEFAULT_ARCHIVE = "ZeroCDC_One_to_Many_arXiv-1.0.tar.gz"
DEFAULT_GUIDE = "ZEROCDC_ARXIV_SUBMISSION.md"
LOG_ERROR_RE = re.compile(
    r"Overfull \\|undefined|multiply defined|Float too large|"
    r"^LaTeX(?: Font)? Warning:|"
    r"^Package [^\n]+? Warning:",
    re.IGNORECASE | re.MULTILINE,
)
BLG_ERROR_RE = re.compile(r"Warning--|error message", re.IGNORECASE)
RANGE_RE = re.compile(r"(?<=\d)--(?=\d)")
BIB_CMD_RE = re.compile(r"\\bibliography\{([^}]+)\}")
DOC_CLASS_RE = re.compile(r"^\s*\\documentclass(?:\[[^\]]*\])?\{", re.MULTILINE)
OUTPUT_PAGES_RE = re.compile(r"Output written on [^\n(]*\((\d+)\s+pages?,")
TITLE_RE = re.compile(r"\\title\{((?:[^{}]|\{[^{}]*\})+)\}")
AUTHOR_RE = re.compile(r"\\author\{((?:[^{}]|\{[^{}]*\})+)\}")
ABSTRACT_RE = re.compile(r"\\begin\{abstract\}(.*?)\\end\{abstract\}", re.DOTALL)


def require_tools(*tools):
    missing = [tool for tool in tools if shutil.which(tool) is None]
    if missing:
        raise SystemExit(f"Missing required tool(s): {', '.join(missing)}")


def git(*args):
    return subprocess.check_output(["git", *args], text=True).strip()


def normalize_bbl(text):
    """Preserve BibTeX source ranges while spelling out numeric ranges in print."""
    return RANGE_RE.sub(" to ", text)


def rewrite_main_tex(text):
    """Prepare main.tex for arXiv AutoTeX: force pdflatex and point to main.bbl."""
    match = BIB_CMD_RE.search(text)
    if match is None:
        raise ValueError("main.tex is missing a \\bibliography{...} command")
    rewritten, count = BIB_CMD_RE.subn(r"\\bibliography{main}", text, count=1)
    if count != 1:
        raise ValueError("expected exactly one \\bibliography{...} command in main.tex")
    first_nonempty = next((line.strip() for line in rewritten.splitlines() if line.strip()), "")
    if not first_nonempty.startswith(r"\pdfoutput=1"):
        rewritten = "\\pdfoutput=1\n" + rewritten
    return rewritten


def parse_fls_inputs(fls_text, paper_dir):
    """Return sorted relative POSIX paths of .tex files inside paper_dir read by pdflatex."""
    root = Path(paper_dir).resolve()
    found = set()
    for raw_line in fls_text.splitlines():
        if not raw_line.startswith("INPUT "):
            continue
        raw_path = raw_line[6:].strip()
        if not raw_path:
            continue
        candidate = Path(raw_path)
        if not candidate.is_absolute():
            candidate = root / candidate
        try:
            resolved = candidate.resolve(strict=True)
        except OSError:
            continue
        try:
            rel = resolved.relative_to(root)
        except ValueError:
            continue
        if rel.suffix != ".tex":
            continue
        parts = rel.parts
        if "build" in parts or any(part.startswith(".") or part.startswith("._") for part in parts):
            continue
        found.add(rel.as_posix())
    if "main.tex" not in found:
        raise ValueError("recorder output did not include main.tex")
    return sorted(found)


def check_latex_log(log_text, blg_text=""):
    """Return warning/error lines matching the repository paper-build gate."""
    issues = [line for line in log_text.splitlines() if LOG_ERROR_RE.search(line)]
    issues.extend(line for line in blg_text.splitlines() if BLG_ERROR_RE.search(line))
    return issues


def validate_archive_relpath(rel_path):
    path = Path(rel_path)
    if not rel_path or path.is_absolute() or ".." in path.parts:
        raise ValueError(f"invalid archive path: {rel_path}")
    if any(part.startswith(".") or part.startswith("._") for part in path.parts):
        raise ValueError(f"hidden or macOS metadata path forbidden: {rel_path}")
    if rel_path.endswith((".bib", ".pdf", ".aux", ".log", ".out", ".fls", ".blg")):
        raise ValueError(f"unexpected non-source artifact in arXiv archive: {rel_path}")


def pack_arxiv_tarball(files, destination, epoch):
    """Write a reproducible flat-root USTAR tar.gz with POSIX 0644 headers and zero xattrs."""
    if "main.tex" not in files or "main.bbl" not in files:
        raise ValueError("arXiv archive requires both main.tex and main.bbl at root")
    docclass_files = [
        name for name, data in sorted(files.items())
        if name.endswith(".tex") and DOC_CLASS_RE.search(data.decode("utf-8"))
    ]
    if docclass_files != ["main.tex"]:
        raise ValueError(f"expected exactly main.tex to declare \\documentclass, got {docclass_files}")
    for name in sorted(files):
        validate_archive_relpath(name)
    destination = Path(destination)
    destination.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=destination.parent, delete=False) as tmp:
        tmp_path = Path(tmp.name)
    try:
        with tmp_path.open("wb") as raw:
            with gzip.GzipFile(filename="", fileobj=raw, mode="wb", mtime=0) as gz:
                with tarfile.open(fileobj=gz, mode="w|", format=tarfile.USTAR_FORMAT) as archive:
                    for name in sorted(files):
                        data = files[name]
                        info = tarfile.TarInfo(name)
                        info.size = len(data)
                        info.mode = 0o644
                        info.uid = 0
                        info.gid = 0
                        info.uname = ""
                        info.gname = ""
                        info.mtime = epoch
                        archive.addfile(info, io.BytesIO(data))
        digest = hashlib.sha256(tmp_path.read_bytes()).hexdigest()
        tmp_path.replace(destination)
    except Exception:
        tmp_path.unlink(missing_ok=True)
        raise
    return digest


def _run_pdflatex(work_dir, env, recorder=False, build_dir=None):
    cmd = ["pdflatex", "-halt-on-error", "-interaction=nonstopmode"]
    if recorder:
        cmd.append("-recorder")
    if build_dir is not None:
        cmd.append(f"-output-directory={build_dir}")
    cmd.append("main.tex")
    result = subprocess.run(cmd, cwd=work_dir, env=env, capture_output=True, text=True)
    if result.returncode != 0:
        tail = "\n".join((result.stdout + "\n" + result.stderr).splitlines()[-30:])
        raise RuntimeError(f"pdflatex failed in {work_dir}:\n{tail}")


def _copy_paper_sources(source_dir, dest_dir):
    for item in sorted(source_dir.rglob("*")):
        rel = item.relative_to(source_dir)
        if "build" in rel.parts or any(part.startswith(".") or part.startswith("._") for part in rel.parts):
            continue
        target = dest_dir / rel
        if item.is_dir():
            target.mkdir(parents=True, exist_ok=True)
        elif item.is_file():
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(item, target)


def _needs_rerun(log_text):
    return "Rerun LaTeX" in log_text or "Rerun to get" in log_text


def stage_arxiv_files(paper_dir, epoch):
    """Compile a copy of paper_dir with recorder+bibtex and return staged archive contents."""
    paper_dir = Path(paper_dir).resolve()
    env = dict(os.environ, SOURCE_DATE_EPOCH=str(epoch), FORCE_SOURCE_DATE="1")
    with tempfile.TemporaryDirectory() as tmp:
        stage = Path(tmp) / "paper"
        build = stage / "build"
        stage.mkdir()
        _copy_paper_sources(paper_dir, stage)
        build.mkdir()
        _run_pdflatex(stage, env, recorder=True, build_dir="build")
        bib = subprocess.run(
            ["bibtex", "build/main"], cwd=stage, env=env, capture_output=True, text=True
        )
        if bib.returncode != 0:
            raise RuntimeError(f"bibtex failed:\n{bib.stdout}\n{bib.stderr}")
        bbl_path = build / "main.bbl"
        bbl_text = normalize_bbl(bbl_path.read_text(encoding="utf-8"))
        bbl_path.write_text(bbl_text, encoding="utf-8")
        for pass_num in (1, 2, 3, 4):
            _run_pdflatex(stage, env, recorder=(pass_num >= 3), build_dir="build")
            log_text = (build / "main.log").read_text(encoding="utf-8", errors="replace")
            if pass_num >= 2 and not _needs_rerun(log_text):
                break
        if not (build / "main.fls").exists():
            _run_pdflatex(stage, env, recorder=True, build_dir="build")
        blg_text = (build / "main.blg").read_text(encoding="utf-8", errors="replace")
        log_text = (build / "main.log").read_text(encoding="utf-8", errors="replace")
        issues = check_latex_log(log_text, blg_text)
        if issues:
            raise RuntimeError("paper compile reported warnings/errors:\n" + "\n".join(issues))
        rel_inputs = parse_fls_inputs((build / "main.fls").read_text(encoding="utf-8"), stage)
        files = {}
        for rel in rel_inputs:
            content = (stage / rel).read_text(encoding="utf-8")
            if rel == "main.tex":
                content = rewrite_main_tex(content)
            files[rel] = content.encode("utf-8")
        files["main.bbl"] = bbl_text.encode("utf-8")
    return files


def verify_standalone_compile(tarball, epoch):
    """Extract tarball into an empty dir and verify pdflatex-only compilation succeeds cleanly."""
    env = dict(os.environ, SOURCE_DATE_EPOCH=str(epoch), FORCE_SOURCE_DATE="1")
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        with tarfile.open(tarball, "r:gz") as archive:
            members = archive.getmembers()
            names = [member.name for member in members]
            if "main.tex" not in names or "main.bbl" not in names:
                raise RuntimeError("archive missing root main.tex or main.bbl")
            for member in members:
                if member.mode != 0o644 or member.uid != 0 or member.gid != 0:
                    raise RuntimeError(f"non-canonical header on {member.name}")
                validate_archive_relpath(member.name)
                if not member.isfile():
                    raise RuntimeError(f"non-file member in archive: {member.name}")
                dest = root / member.name
                dest.parent.mkdir(parents=True, exist_ok=True)
                dest.write_bytes(archive.extractfile(member).read())
        for pass_num in (1, 2, 3, 4):
            _run_pdflatex(root, env)
            log_text = (root / "main.log").read_text(encoding="utf-8", errors="replace")
            if pass_num >= 2 and not _needs_rerun(log_text):
                break
        if _needs_rerun(log_text):
            raise RuntimeError("standalone compile still requested a LaTeX rerun after 4 passes")
        issues = check_latex_log(log_text)
        if issues:
            raise RuntimeError("standalone compile reported warnings/errors:\n" + "\n".join(issues))
        match = OUTPUT_PAGES_RE.search(log_text)
        if match is None:
            raise RuntimeError("could not determine page count from standalone main.log")
        pages = int(match.group(1))
        pdf_sha = hashlib.sha256((root / "main.pdf").read_bytes()).hexdigest()
        return pages, pdf_sha, len(names)


def _clean_tex_text(raw):
    text = re.sub(r"\\state\{([^}]*)\}", r"\1", raw)
    text = re.sub(r"\\id\{([^}]*)\}", r"\1", text)
    text = re.sub(r"\\emph\{([^}]*)\}", r"\1", text)
    text = text.replace(r"\_", "_")
    text = text.replace(r"\%", "%")
    text = text.replace("~", " ")
    paragraphs = []
    for block in re.split(r"\n\s*\n", text.strip()):
        joined = " ".join(line.strip() for line in block.splitlines() if line.strip())
        paragraphs.append(joined)
    return "\n\n".join(paragraphs)


def render_submission_guide(main_tex, archive_name, archive_size, archive_sha, file_count, pages, revision, dirty):
    title_match = TITLE_RE.search(main_tex)
    author_match = AUTHOR_RE.search(main_tex)
    abs_match = ABSTRACT_RE.search(main_tex)
    if not (title_match and author_match and abs_match):
        raise ValueError("main.tex missing \\title, \\author, or abstract environment")
    title = _clean_tex_text(title_match.group(1))
    author = _clean_tex_text(author_match.group(1))
    abstract = _clean_tex_text(abs_match.group(1))
    if len(abstract) > 1920:
        raise ValueError(f"abstract exceeds arXiv 1,920-character limit ({len(abstract)} chars)")
    status = "dirty dry-run" if dirty else "clean commit"
    return (
        "# ZeroCDC Systems Paper arXiv Submission Guide\n\n"
        f"Prepared locally from Git revision `{revision}` ({status}). "
        "No external upload has been executed. ZeroCDC requires no source-log access. "
        "The source database continues writing its ordinary crash-recovery log.\n\n"
        "## Archive to Upload\n\n"
        "Upload only the standalone TeX source archive below on arXiv. "
        "Do not upload a precompiled PDF or `.bib` file.\n\n"
        f"- **Archive path:** `dist/arxiv/{archive_name}`\n"
        f"- **Archive size:** `{archive_size:,}` bytes (`{file_count}` files, `main.tex` at archive root)\n"
        f"- **SHA-256:** `{archive_sha}`\n"
        f"- **Standalone `pdflatex` check:** `{pages}` pages, `0` LaTeX warnings, `0` overfull boxes\n\n"
        "## Packaging Checks\n\n"
        "1. `main.tex` sits at the archive root with `\\pdfoutput=1` on line 1.\n"
        "2. Precompiled, range-normalized `main.bbl` sits beside `main.tex` with `\\bibliography{main}`.\n"
        "3. Only the `.tex` files read by `main.tex` (via `pdflatex -recorder`) plus `main.bbl` are included, preserving subdirectories relative to `paper/`.\n"
        "4. Packed with USTAR format, mode `0644`, `uid=0`, `gid=0`, zero macOS extended attributes, and deterministic commit timestamps.\n\n"
        "## Metadata Fields\n\n"
        "- **Primary category:** `cs.DB` (Computer Science - Databases)\n"
        "- **Optional cross-lists:** `cs.DC` (Distributed, Parallel, and Cluster Computing)\n"
        f"- **Title:**\n\n```text\n{title}\n```\n\n"
        f"- **Authors:**\n\n```text\n{author}\n```\n\n"
        f"- **Abstract** (`{len(abstract):,}` characters, limit `1,920`):\n\n```text\n{abstract}\n```\n\n"
        "- **Comments:**\n\n```text\n"
        f"{pages} pages. Companion theory paper: https://arxiv.org/abs/2612.25885 "
        "(formal artifact DOI: 10.5281/zenodo.25225648).\n"
        "```\n"
    )


def _validate_bundle_filenames(archive_name, guide_name):
    sha_name = f"{archive_name}.sha256"
    names = {
        "archive_name": archive_name,
        "sha_name": sha_name,
        "guide_name": guide_name,
    }
    for label, name in names.items():
        if not name or "/" in name or "\\" in name or name in {".", ".."} or Path(name).name != name:
            raise ValueError(f"{label} must be a single filename segment: {name!r}")
    if len(set(names.values())) != 3:
        raise ValueError(
            f"bundle output filenames must be distinct: archive={archive_name!r}, sha={sha_name!r}, guide={guide_name!r}"
        )
    return sha_name


def build_and_publish_bundle(
    paper_dir,
    output_dir,
    archive_name,
    guide_name,
    epoch,
    revision,
    dirty,
    stage_fn=stage_arxiv_files,
    verify_fn=verify_standalone_compile,
):
    """Stage, verify standalone compilation, and atomically publish artifacts only on full pass."""
    sha_name = _validate_bundle_filenames(archive_name, guide_name)
    files = stage_fn(paper_dir, epoch)
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    archive_path = output_dir / archive_name
    sha_path = output_dir / sha_name
    guide_path = output_dir / guide_name
    main_tex = (Path(paper_dir) / "main.tex").read_text(encoding="utf-8")

    with tempfile.TemporaryDirectory(dir=output_dir) as stage_tmp:
        stage_dir = Path(stage_tmp)
        staged_archive = stage_dir / archive_name
        staged_sha = stage_dir / sha_name
        staged_guide = stage_dir / guide_name

        digest = pack_arxiv_tarball(files, staged_archive, epoch)
        pages, pdf_sha, file_count = verify_fn(staged_archive, epoch)
        guide_text = render_submission_guide(
            main_tex,
            archive_name,
            staged_archive.stat().st_size,
            digest,
            file_count,
            pages,
            revision,
            dirty,
        )
        staged_sha.write_text(f"{digest}  {archive_name}\n", encoding="utf-8")
        staged_guide.write_text(guide_text, encoding="utf-8")

        os.replace(staged_archive, archive_path)
        os.replace(staged_sha, sha_path)
        os.replace(staged_guide, guide_path)

    return digest, archive_path, sha_path, guide_path, file_count, pages, pdf_sha


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--paper-dir", type=Path, default=Path("paper"))
    parser.add_argument("--output-dir", type=Path, default=Path("dist/arxiv"))
    parser.add_argument("--archive-name", default=DEFAULT_ARCHIVE)
    parser.add_argument("--guide-name", default=DEFAULT_GUIDE)
    parser.add_argument("--allow-dirty", action="store_true")
    args = parser.parse_args()

    if not Path("Cargo.toml").is_file() or not (args.paper_dir / "main.tex").is_file():
        raise SystemExit("Run from the repository root containing Cargo.toml and paper/main.tex")
    require_tools("git", "pdflatex", "bibtex")
    dirty = bool(git("status", "--porcelain"))
    if dirty and not args.allow_dirty:
        raise SystemExit("Working tree is dirty. Commit changes first or pass --allow-dirty for dry runs")

    revision = git("rev-parse", "HEAD")
    epoch = int(git("show", "-s", "--format=%ct", revision))
    digest, archive_path, sha_path, guide_path, file_count, pages, pdf_sha = build_and_publish_bundle(
        args.paper_dir,
        args.output_dir,
        args.archive_name,
        args.guide_name,
        epoch,
        revision,
        dirty,
    )
    print(f"{digest}  {archive_path} ({file_count} files, {pages} pages, pdf_sha={pdf_sha})")
    print(f"wrote {sha_path} and {guide_path}")


if __name__ == "__main__":
    main()
