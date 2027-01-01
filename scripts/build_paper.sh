#!/usr/bin/env bash
set -euo pipefail
for tool in pdflatex bibtex python3; do
  command -v "$tool" >/dev/null || { echo "Missing $tool" >&2; exit 2; }
done
build() (
  cd "$1"
  mkdir -p build
  pdflatex -halt-on-error -interaction=nonstopmode -output-directory=build main.tex >build/typeset.log || { tail -25 build/typeset.log; exit 1; }
  bibtex build/main >build/bibliography.log || { cat build/bibliography.log; exit 1; }
  # Preserve standard BibTeX page fields and spell out numeric ranges in print.
  python3 - <<'PY'
from pathlib import Path
import re

file = Path("build/main.bbl")
file.write_text(re.sub(r"(?<=\d)--(?=\d)", " to ", file.read_text()))
PY
  for pass in 1 2 3; do
    pdflatex -halt-on-error -interaction=nonstopmode -output-directory=build main.tex >build/typeset.log || { tail -25 build/typeset.log; exit 1; }
    if [[ "$pass" -ge 2 ]] && ! grep -q 'Rerun LaTeX' build/main.log; then
      break
    fi
  done
  if grep -Ei 'Overfull|undefined|multiply defined|^Package (hyperref|pbalance) Warning:' build/main.log ||
     grep -Ei 'Warning--|error message' build/main.blg; then
    exit 1
  fi
  grep 'Output written' build/main.log
)
case "${1:-all}" in
  systems) build paper ;;
  figures)
    mkdir -p figures/build
    pdflatex -halt-on-error -interaction=nonstopmode -output-directory=figures/build figures/comparison.tex
    if grep -Ei 'Overfull|undefined|multiply defined' figures/build/comparison.log; then exit 1; fi
    ;;
  all)
    build paper
    # Keep the article links identical in a working tree and the archive.
    # The prebuilt files in an extracted archive belong to its manifest.
    if [[ -e .git && ! -e bundle_extras/revision ]]; then
      mkdir -p bundle_extras
      cp paper/build/main.pdf bundle_extras/systems.pdf
    fi
    ;;
  *) echo "Use systems, figures or all" >&2; exit 2 ;;
esac
