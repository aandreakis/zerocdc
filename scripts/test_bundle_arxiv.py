"""Unit tests for deterministic arXiv AutoTeX packaging."""
import hashlib
from pathlib import Path
import tarfile
import tempfile
import unittest

try:
    from bundle_arxiv import (
        build_and_publish_bundle,
        check_latex_log,
        normalize_bbl,
        pack_arxiv_tarball,
        parse_fls_inputs,
        render_submission_guide,
        rewrite_main_tex,
    )
except ModuleNotFoundError:
    from scripts.bundle_arxiv import (
        build_and_publish_bundle,
        check_latex_log,
        normalize_bbl,
        pack_arxiv_tarball,
        parse_fls_inputs,
        render_submission_guide,
        rewrite_main_tex,
    )


class BundleArxivTest(unittest.TestCase):
    def test_rewrite_main_tex_prepends_pdfoutput_and_rewrites_bibliography(self):
        src = "\\documentclass{article}\n\\begin{document}\n\\bibliography{references}\n\\end{document}\n"
        out = rewrite_main_tex(src)
        self.assertTrue(out.startswith("\\pdfoutput=1\n"))
        self.assertIn("\\bibliography{main}", out)
        self.assertNotIn("\\bibliography{references}", out)
        # Idempotent for \pdfoutput=1 when already present.
        out2 = rewrite_main_tex(out)
        self.assertEqual(out2.count("\\pdfoutput=1"), 1)
        with self.assertRaisesRegex(ValueError, "missing"):
            rewrite_main_tex("\\documentclass{article}\\begin{document}\\end{document}\n")

    def test_normalize_bbl_spells_out_numeric_ranges_only(self):
        bbl = "pages 123--456, 2020. URL https://example.org/a--b and item foo--bar.\n"
        self.assertEqual(
            normalize_bbl(bbl),
            "pages 123 to 456, 2020. URL https://example.org/a--b and item foo--bar.\n",
        )

    def test_parse_fls_inputs_keeps_only_paper_tex_files(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / "paper"
            for rel in (
                "main.tex",
                "reconciliation/overview.tex",
                "figures/merge.tex",
                "build/old.tex",
                "references.bib",
                ".hidden.tex",
                "._appledouble.tex",
            ):
                path = root / rel
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text("x\n", encoding="utf-8")
            outside = Path(directory) / "system.tex"
            outside.write_text("y\n", encoding="utf-8")
            fls = "\n".join([
                f"INPUT {root / 'main.tex'}",
                "INPUT ./reconciliation/overview.tex",
                f"INPUT {root / 'figures' / 'merge.tex'}",
                f"INPUT {root / 'figures' / 'merge.tex'}",
                f"INPUT {root / 'build' / 'old.tex'}",
                f"INPUT {root / 'references.bib'}",
                f"INPUT {root / '.hidden.tex'}",
                f"INPUT {root / '._appledouble.tex'}",
                f"INPUT {outside}",
                "OUTPUT build/main.pdf",
                "INPUT /usr/share/texmf/tex/latex/base/article.cls",
            ])
            self.assertEqual(
                parse_fls_inputs(fls, root),
                ["figures/merge.tex", "main.tex", "reconciliation/overview.tex"],
            )
            with self.assertRaisesRegex(ValueError, "main.tex"):
                parse_fls_inputs(f"INPUT {root / 'figures' / 'merge.tex'}\n", root)

    def test_pack_arxiv_tarball_is_deterministic_flat_and_clean(self):
        files_a = {
            "reconciliation/a.tex": b"section a\n",
            "main.tex": b"\\pdfoutput=1\n\\documentclass{article}\n\\begin{document}\\end{document}\n",
            "main.bbl": b"\\begin{thebibliography}{1}\\end{thebibliography}\n",
        }
        files_b = dict(reversed(list(files_a.items())))
        with tempfile.TemporaryDirectory() as directory:
            first = Path(directory) / "first.tar.gz"
            second = Path(directory) / "second.tar.gz"
            sha1 = pack_arxiv_tarball(files_a, first, 1700000000)
            sha2 = pack_arxiv_tarball(files_b, second, 1700000000)
            self.assertEqual(sha1, sha2)
            self.assertEqual(first.read_bytes(), second.read_bytes())
            self.assertEqual(hashlib.sha256(first.read_bytes()).hexdigest(), sha1)
            with tarfile.open(first, "r:gz") as archive:
                names = archive.getnames()
                self.assertEqual(names, ["main.bbl", "main.tex", "reconciliation/a.tex"])
                for member in archive.getmembers():
                    self.assertEqual(member.mode, 0o644)
                    self.assertEqual(member.uid, 0)
                    self.assertEqual(member.gid, 0)
                    self.assertEqual(member.uname, "")
                    self.assertEqual(member.gname, "")
                    self.assertEqual(member.mtime, 1700000000)
                    self.assertEqual(member.pax_headers, {})
            bad_bib = dict(files_a, **{"references.bib": b"@misc{a}\n"})
            with self.assertRaisesRegex(ValueError, "non-source"):
                pack_arxiv_tarball(bad_bib, Path(directory) / "bad1.tar.gz", 1700000000)
            bad_doc = dict(files_a, **{"extra.tex": b"\\documentclass{article}\n"})
            with self.assertRaisesRegex(ValueError, "documentclass"):
                pack_arxiv_tarball(bad_doc, Path(directory) / "bad2.tar.gz", 1700000000)
            bad_meta = dict(files_a, **{"reconciliation/._a.tex": b"junk"})
            with self.assertRaisesRegex(ValueError, "forbidden"):
                pack_arxiv_tarball(bad_meta, Path(directory) / "bad3.tar.gz", 1700000000)

    def test_check_latex_log_catches_warnings_and_errors(self):
        self.assertEqual(check_latex_log("Output written on main.pdf (12 pages, 100 bytes)."), [])
        issues = check_latex_log(
            "Overfull \\hbox (2.1pt too wide)\n"
            "LaTeX Warning: Reference `x' undefined\n"
            "LaTeX Font Warning: Font shape `OT1/cmr/m/n' undefined\n"
            "Package balance Warning: ok?\n"
            "Package fontenc Warning: fallback glyph used\n",
            "Warning--empty journal in foo\n",
        )
        self.assertEqual(len(issues), 6)

    def test_render_submission_guide_enforces_abstract_limit_and_unescapes_underscores(self):
        tex = (
            "\\title{ZeroCDC: One-to-Many Replication Without a Change Log}\n"
            "\\author{Andreas Andreakis}\n"
            "\\begin{abstract}\nFirst sentence with \\state{paid}, 0\\% drift and force\\_refresh\\_every.\n\nSecond paragraph.\n\\end{abstract}\n"
        )
        guide = render_submission_guide(tex, "a.tar.gz", 1234, "0" * 64, 10, 12, "f" * 40, False)
        self.assertIn("`main.tex` at archive root", guide)
        self.assertNotIn("flat root", guide)
        self.assertIn("2612.25885", guide)
        self.assertIn("10.5281/zenodo.25225648", guide)
        self.assertIn("First sentence with paid, 0% drift and force_refresh_every.", guide)
        self.assertNotIn("force\\_refresh\\_every", guide)
        self.assertNotIn("0\\%", guide)
        too_long = "\\title{T}\\author{A}\\begin{abstract}" + ("x" * 1921) + "\\end{abstract}"
        with self.assertRaisesRegex(ValueError, "1,920"):
            render_submission_guide(too_long, "a.tar.gz", 1, "0" * 64, 1, 1, "f" * 40, False)

    def test_atomic_publish_preserves_existing_bundle_on_verify_failure(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            paper_dir = root / "paper"
            out_dir = root / "dist"
            paper_dir.mkdir()
            out_dir.mkdir()
            (paper_dir / "main.tex").write_text(
                "\\title{T}\n\\author{A}\n\\begin{abstract}\nClean.\n\\end{abstract}\n",
                encoding="utf-8",
            )
            archive_path = out_dir / "a.tar.gz"
            sha_path = out_dir / "a.tar.gz.sha256"
            guide_path = out_dir / "GUIDE.md"
            archive_path.write_bytes(b"old-archive")
            sha_path.write_text("old-sha\n", encoding="utf-8")
            guide_path.write_text("old-guide\n", encoding="utf-8")

            staged_files = {
                "main.tex": b"\\pdfoutput=1\n\\documentclass{article}\n\\begin{document}\\end{document}\n",
                "main.bbl": b"\\begin{thebibliography}{1}\\end{thebibliography}\n",
            }

            def fail_verify(_tarball, _epoch):
                raise RuntimeError("standalone pdflatex failed")

            with self.assertRaisesRegex(RuntimeError, "standalone pdflatex failed"):
                build_and_publish_bundle(
                    paper_dir,
                    out_dir,
                    "a.tar.gz",
                    "GUIDE.md",
                    1700000000,
                    "f" * 40,
                    False,
                    stage_fn=lambda _p, _e: staged_files,
                    verify_fn=fail_verify,
                )

            self.assertEqual(archive_path.read_bytes(), b"old-archive")
            self.assertEqual(sha_path.read_text(encoding="utf-8"), "old-sha\n")
            self.assertEqual(guide_path.read_text(encoding="utf-8"), "old-guide\n")

            build_and_publish_bundle(
                paper_dir,
                out_dir,
                "a.tar.gz",
                "GUIDE.md",
                1700000000,
                "f" * 40,
                False,
                stage_fn=lambda _p, _e: staged_files,
                verify_fn=lambda _t, _e: (12, "b" * 64, 2),
            )
            self.assertNotEqual(archive_path.read_bytes(), b"old-archive")
            self.assertIn("a.tar.gz", sha_path.read_text(encoding="utf-8"))
            self.assertIn("12", guide_path.read_text(encoding="utf-8"))

    def test_publish_rejects_colliding_or_nested_filenames(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            paper_dir = root / "paper"
            out_dir = root / "dist"
            paper_dir.mkdir()
            (paper_dir / "main.tex").write_text(
                "\\title{T}\\author{A}\\begin{abstract}Clean.\\end{abstract}\n",
                encoding="utf-8",
            )
            staged = {
                "main.tex": b"\\pdfoutput=1\n\\documentclass{article}\n\\begin{document}\\end{document}\n",
                "main.bbl": b"\\begin{thebibliography}{1}\\end{thebibliography}\n",
            }
            for arch, guide in (
                ("same.tar.gz", "same.tar.gz"),
                ("same.tar.gz", "same.tar.gz.sha256"),
                ("sub/a.tar.gz", "GUIDE.md"),
                ("a.tar.gz", "../GUIDE.md"),
            ):
                with self.assertRaises(ValueError):
                    build_and_publish_bundle(
                        paper_dir,
                        out_dir,
                        arch,
                        guide,
                        1700000000,
                        "f" * 40,
                        False,
                        stage_fn=lambda _p, _e: staged,
                        verify_fn=lambda _t, _e: (1, "b" * 64, 2),
                    )


if __name__ == "__main__":
    unittest.main()
