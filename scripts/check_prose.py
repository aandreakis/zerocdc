#!/usr/bin/env python3
"""ZeroCDC repository hygiene checker.

Two classes of checks:

1. Prose checks (only `.md`, `.tex`, and `.bib` files, only OUTSIDE code):
   em dash, en dash, semicolon, curly quotes, question mark, and TeX `--`/`---` dashes
   (with `.bib` files exempt from `QUESTION_MARK` and `TEX_EN_DASH` to permit
   standard BibTeX published titles and `--` page ranges while keeping all
   repo-wide and remaining prose rules enforced).
   Markdown: CommonMark fenced code blocks (including blockquoted fences and
   backtick-free info-string validation) and single/multi-line inline code spans
   are stripped; `mermaid` fenced blocks are validated against repository hygiene rules
   (allowed diagram types, quoted labels on special chars, zero HTML tags).
   LaTeX: comments (handling even backslash prefixes), verbatim-like environments,
   inline/display math, \\verb, and brace-balanced \\texttt{}, \\url{}, \\path{},
   \\href{} URLs, \\cite{}, \\ref{}, and \\label{} are stripped.

2. Repository-wide checks (every tracked or untracked text file, code included):
   email addresses, machine-local home directory paths, hardcoded local
   installation prefixes in `scripts/*.sh`, `scripts/*.py`, and `docker/**`,
   and dishonest source-log wording (claims that the source database skips its
   own crash-recovery log), checked both per-line and across line-wrapped text.
   Missing tracked files, dangling tracked symlinks, git listing errors inside
   a git worktree, and NUL bytes inside prose files fail closed.

Exit status: 0 when clean, 1 when any violation is found, 2 on internal error.
Output format: path:line:col: RULE: excerpt
"""

from __future__ import annotations

import os
import re
import subprocess
import sys
from typing import Iterable, List, Tuple

PROSE_EXTS = (".md", ".tex", ".bib")
SKIP_DIRS = {".git", "target", ".lake", "node_modules", "build", "_build", ".venv", "__pycache__"}

PROSE_RULES: List[Tuple[str, "re.Pattern[str]"]] = [
    ("EM_DASH", re.compile("\u2014")),
    ("EN_DASH", re.compile("\u2013")),
    ("SEMICOLON", re.compile(";")),
    ("CURLY_QUOTE", re.compile("[\u2018\u2019\u201c\u201d]")),
    ("QUESTION_MARK", re.compile(r"\?")),
]

TEX_EXTRA_RULES: List[Tuple[str, "re.Pattern[str]"]] = [
    ("TEX_EM_DASH", re.compile(r"---")),
    ("TEX_EN_DASH", re.compile(r"(?<!-)--(?!-)")),
]

BIB_PROSE_RULES: List[Tuple[str, "re.Pattern[str]"]] = [
    (name, pat)
    for name, pat in (PROSE_RULES + TEX_EXTRA_RULES)
    if name not in {"QUESTION_MARK", "TEX_EN_DASH"}
]

# Patterns are assembled from fragments so this file never contains the
# literal strings it forbids.
_HOME_ROOTS = "|".join(["Us" + "ers", "ho" + "me"])
_WAL = "W" + "AL"
_BINLOG = "bin" + "log"
_REDO = "re" + "do"
_ELIM = "elimi" + "nat"
_ZERO = "ze" + "ro"
_WITHOUT = "with" + "out"
_LOCAL_PREFIXES = "|".join([
    re.escape("/" + "opt" + "/" + "homebrew"),
    re.escape("/" + "usr" + "/" + "local"),
])
DISHONEST_RULES: List[Tuple[str, "re.Pattern[str]"]] = [
    ("DISHONEST_WAL", re.compile(r"\b" + _ZERO + r"[\s\-]+(?:database[\s\-]+)?" + _WAL + r"\b", re.IGNORECASE)),
    ("DISHONEST_WAL", re.compile(r"\b" + _WAL + r"[\s\-]*free\b", re.IGNORECASE)),
    ("DISHONEST_WAL", re.compile(r"\bno[\s\-]+" + _WAL + r"\b(?!\s+access\b)", re.IGNORECASE)),
    ("DISHONEST_WAL", re.compile(r"\bremoves\s+the\s+log\s+entirely\b", re.IGNORECASE)),
    ("DISHONEST_WAL", re.compile(r"\bwith\s+no\s+log\b", re.IGNORECASE)),
    ("DISHONEST_WAL", re.compile(r"\b" + _WITHOUT + r"\s+a\s+" + "sou" + r"rce\s+(?:com" + r"mit\s+)?log\b(?!\s+access\b)", re.IGNORECASE)),
    ("DISHONEST_WAL", re.compile(r"\b" + _WITHOUT + r"\s+(?:a\s+)?" + _BINLOG + r"\b(?!\s+(?:access|reader|readers)\b)", re.IGNORECASE)),
    ("DISHONEST_WAL", re.compile(r"\b" + _WITHOUT + r"\s+(?:a\s+)?" + _WAL + r"\b(?!\s+(?:access|reader|readers)\b)", re.IGNORECASE)),
    ("DISHONEST_WAL", re.compile(r"\b" + _ELIM + r"(?:e|es|ed|ing)\s+(?:the\s+)?(?:source\s+)?" + _WAL + r"\b", re.IGNORECASE)),
    ("DISHONEST_WAL", re.compile(r"\bno[\s\-]+" + _REDO + r"[\s\-]+log\b(?!\s+(?:access|reader|readers)\b)", re.IGNORECASE)),
    ("DISHONEST_WAL", re.compile(r"\b" + _ZERO + r"[\s\-]+log\b(?!\s+(?:access|reader|readers)\b)", re.IGNORECASE)),
]

REPO_LINE_RULES: List[Tuple[str, "re.Pattern[str]"]] = [
    ("EMAIL", re.compile(r"[A-Za-z0-9._%+\-]+@[A-Za-z0-9\-]+(?:\.[A-Za-z0-9\-]+)*\.[A-Za-z]{2,}")),
    ("LOCAL_PATH", re.compile(r"(?<![A-Za-z0-9_.])/(?:" + _HOME_ROOTS + r")/")),
    ("LOCAL_PATH_WIN", re.compile(r"[A-Za-z]:\\(?:" + "Us" + "ers" + r")\\", re.IGNORECASE)),
] + DISHONEST_RULES

SCRIPT_PREFIX_RULES: List[Tuple[str, "re.Pattern[str]"]] = [
    ("HARDCODED_PREFIX", re.compile(r"(?<![A-Za-z0-9_.\-])(?:" + _LOCAL_PREFIXES + r")(?:/|\b)")),
]

BLOCKQUOTE_PREFIX_RE = re.compile(r"^(?:\s{0,3}>\s?)*")
FENCE_OPEN_RE = re.compile(r"^\s{0,3}(`{3,}|~{3,})(.*)$")
FENCE_CLOSE_RE = re.compile(r"^\s{0,3}(`{3,}|~{3,})\s*$")

TEX_STRIP_COMMANDS = ("texttt", "url", "path", "href", "cite", "ref", "label")

ALLOWED_MERMAID_TYPES = {
    "flowchart",
    "sequenceDiagram",
    "stateDiagram-v2",
    "classDiagram",
    "erDiagram",
    "xychart-beta",
}
MERMAID_HTML_TAG_RE = re.compile(r"</?[A-Za-z][A-Za-z0-9-]*(?:\s+[^<>]*)?/?>")
MERMAID_SPECIAL_LABEL_CHARS_RE = re.compile(r"[()\[\]{}:;,<>&/]")
MERMAID_DIRECTIVE_PREFIXES = (
    "flowchart ",
    "sequenceDiagram",
    "stateDiagram-v2",
    "classDiagram",
    "erDiagram",
    "xychart-beta",
    "subgraph",
    "end",
    "style ",
    "classDef ",
    "class ",
    "linkStyle ",
    "click ",
    "direction ",
)


def repo_root() -> str:
    here = os.path.dirname(os.path.abspath(__file__))
    project = os.path.dirname(here)
    if os.path.isfile(os.path.join(project, "bundle_extras", "revision")):
        return project
    try:
        out = subprocess.run(
            ["git", "-C", here, "rev-parse", "--show-toplevel"],
            check=True, capture_output=True, text=True,
        )
        return out.stdout.strip()
    except (OSError, subprocess.CalledProcessError):
        return os.path.dirname(here)


def list_files(root: str) -> Tuple[List[str], set]:
    """Return (sorted candidate relative paths, set of git-tracked relative paths)."""
    in_git_worktree = os.path.exists(os.path.join(root, ".git"))
    if not in_git_worktree and os.path.isfile(os.path.join(root, "bundle_extras", "revision")):
        return walk_files(root), set()
    try:
        tracked_out = subprocess.run(
            ["git", "-C", root, "ls-files", "-z", "--cached"],
            check=True, capture_output=True,
        )
        other_out = subprocess.run(
            ["git", "-C", root, "ls-files", "-z", "--others", "--exclude-standard"],
            check=True, capture_output=True,
        )
        tracked = {f for f in tracked_out.stdout.decode("utf-8", "replace").split("\0") if f}
        others = {f for f in other_out.stdout.decode("utf-8", "replace").split("\0") if f}
        return sorted(tracked | others), tracked
    except (OSError, subprocess.CalledProcessError) as exc:
        if in_git_worktree:
            raise RuntimeError(
                f"git ls-files failed inside git worktree ({root}): {exc}"
            ) from exc
        return walk_files(root), set()


def walk_files(root: str) -> List[str]:
    found = []
    for d, dirs, names in os.walk(root):
        dirs[:] = [x for x in dirs if x not in SKIP_DIRS and x not in {".tools", ".local", "dist"}]
        for n in names:
            found.append(os.path.relpath(os.path.join(d, n), root))
    return sorted(found)


def read_text(path: str, is_prose: bool) -> Tuple["str | None", "str | None"]:
    """Read file as UTF-8 text with normalized LF line endings. Returns (text, error_rule_msg)."""
    if not os.path.exists(path):
        return None, "MISSING_OR_DANGLING_PATH"
    if os.path.isdir(path):
        return None, None
    with open(path, "rb") as fh:
        data = fh.read()
    if b"\0" in data[:8192]:
        if is_prose:
            return None, "BINARY_PROSE_FILE"
        return None, None
    decoded = data.decode("utf-8", "replace")
    normalized = decoded.replace("\r\n", "\n").replace("\r", "\n")
    return normalized, None


def blank(s: str) -> str:
    return re.sub(r"[^\n]", " ", s)


def _is_escaped(s: str, idx: int) -> bool:
    """Return True iff character at idx is preceded by an odd number of backslashes."""
    bs = 0
    k = idx - 1
    while k >= 0 and s[k] == "\\":
        bs += 1
        k -= 1
    return (bs % 2) == 1


def strip_brace_balanced_tex_commands(text: str, commands: Tuple[str, ...]) -> str:
    """Replace \\cmd[...]{...} with spaces (preserving newlines) using brace balancing."""
    out: List[str] = []
    i = 0
    n = len(text)
    cmd_set = set(commands)
    while i < n:
        if text[i] == "\\" and not _is_escaped(text, i):
            j = i + 1
            while j < n and text[j].isalpha():
                j += 1
            cmd = text[i + 1:j]
            if cmd in cmd_set:
                k = j
                # Skip optional whitespace and optional [...] argument(s) (e.g. \cite[Sec.~10]{key})
                while k < n and text[k] in " \t":
                    k += 1
                while k < n and text[k] == "[":
                    b_depth = 1
                    k += 1
                    while k < n and b_depth > 0:
                        if text[k] == "[" and not _is_escaped(text, k):
                            b_depth += 1
                        elif text[k] == "]" and not _is_escaped(text, k):
                            b_depth -= 1
                        k += 1
                    while k < n and text[k] in " \t":
                        k += 1
                if k < n and text[k] == "{":
                    depth = 1
                    k += 1
                    while k < n and depth > 0:
                        if text[k] == "{" and not _is_escaped(text, k):
                            depth += 1
                        elif text[k] == "}" and not _is_escaped(text, k):
                            depth -= 1
                        k += 1
                    if depth == 0:
                        out.append(blank(text[i:k]))
                        i = k
                        continue
        out.append(text[i])
        i += 1
    return "".join(out)


def strip_markdown_code(text: str) -> List[str]:
    """Strip fenced code blocks (including blockquoted) and single/multi-line inline code spans."""
    lines = text.split("\n")
    non_fence_lines: List[str] = []
    fence_char: "str | None" = None
    fence_len = 0
    for line in lines:
        stripped = BLOCKQUOTE_PREFIX_RE.sub("", line)
        if fence_char is None:
            m = FENCE_OPEN_RE.match(stripped)
            if m:
                marker, info = m.group(1), m.group(2)
                # CommonMark: backtick fence info strings cannot contain backticks.
                if marker[0] == "`" and "`" in info:
                    non_fence_lines.append(line)
                else:
                    fence_char = marker[0]
                    fence_len = len(marker)
                    non_fence_lines.append("")
                continue
            non_fence_lines.append(line)
        else:
            m = FENCE_CLOSE_RE.match(stripped)
            if m and m.group(1)[0] == fence_char and len(m.group(1)) >= fence_len:
                fence_char = None
                fence_len = 0
            non_fence_lines.append("")

    # Strip inline code spans across lines within paragraphs (blank line terminates span).
    joined = "\n".join(non_fence_lines)
    out: List[str] = []
    i = 0
    n = len(joined)
    while i < n:
        if joined[i] == "`":
            j = i
            while j < n and joined[j] == "`":
                j += 1
            run = j - i
            k = j
            close = -1
            while k < n:
                if joined[k] == "\n" and k + 1 < n and joined[k + 1] == "\n":
                    break
                if joined[k] == "`":
                    m = k
                    while m < n and joined[m] == "`":
                        m += 1
                    if m - k == run:
                        close = k
                        break
                    k = m
                else:
                    k += 1
            if close >= 0:
                out.append(blank(joined[i:close + run]))
                i = close + run
                continue
            out.append(joined[i:j])
            i = j
            continue
        out.append(joined[i])
        i += 1
    return "".join(out).split("\n")


def _scan_mermaid_unquoted_labels(line: str) -> List[Tuple[int, str]]:
    """Find flowchart node labels containing special chars that are not double-quoted."""
    bad: List[Tuple[int, str]] = []
    delims = [
        ("[[", "]]"),
        ("((", "))"),
        ("([", "])"),
        ("[(", ")]"),
        ("{{", "}}"),
        ("[", "]"),
        ("(", ")"),
        ("{", "}"),
    ]
    i = 0
    n = len(line)
    while i < n:
        # Skip standalone quoted edge/node strings cleanly
        if line[i] == '"':
            i += 1
            while i < n and line[i] != '"':
                if line[i] == "\\" and i + 1 < n:
                    i += 2
                else:
                    i += 1
            i += 1
            continue
        # Detect node identifier followed immediately by an opening label delimiter
        if line[i].isalnum() or line[i] == "_":
            j = i
            while j < n and (line[j].isalnum() or line[j] in "_-"):
                j += 1
            matched = False
            for open_d, close_d in delims:
                if line.startswith(open_d, j):
                    start_inner = j + len(open_d)
                    if start_inner < n and line[start_inner] == '"':
                        # Quoted label: advance past closing quote and closing delimiter
                        k = start_inner + 1
                        while k < n and line[k] != '"':
                            if line[k] == "\\" and k + 1 < n:
                                k += 2
                            else:
                                k += 1
                        close_pos = line.find(close_d, k + 1)
                        i = (close_pos + len(close_d)) if close_pos >= 0 else n
                        matched = True
                        break
                    # Unquoted label: find matching closing delimiter on this line
                    if len(open_d) == 1:
                        depth = 1
                        k = start_inner
                        while k < n and depth > 0:
                            if line[k] == open_d:
                                depth += 1
                            elif line[k] == close_d:
                                depth -= 1
                            k += 1
                        if depth == 0:
                            inner = line[start_inner:k - 1]
                            if MERMAID_SPECIAL_LABEL_CHARS_RE.search(inner):
                                bad.append((j + 1, line[i:k]))
                            i = k
                            matched = True
                            break
                    else:
                        close_pos = line.find(close_d, start_inner)
                        if close_pos >= 0:
                            inner = line[start_inner:close_pos]
                            if MERMAID_SPECIAL_LABEL_CHARS_RE.search(inner):
                                bad.append((j + 1, line[i:close_pos + len(close_d)]))
                            i = close_pos + len(close_d)
                            matched = True
                            break
            if not matched:
                i = j
            continue
        i += 1
    return bad


def validate_mermaid_blocks(rel: str, text: str) -> List[str]:
    """Validate Mermaid fenced blocks."""
    violations: List[str] = []
    lines = text.split("\n")
    fence_char: "str | None" = None
    fence_len = 0
    in_mermaid = False
    block_start_ln = 0
    block_lines: List[Tuple[int, str]] = []

    def check_block(start_ln: int, items: List[Tuple[int, str]]) -> None:
        diagram_type: "str | None" = None
        for ln, raw in items:
            s = raw.strip()
            if not s or s.startswith("%%"):
                continue
            diagram_type = s.split()[0]
            if diagram_type not in ALLOWED_MERMAID_TYPES:
                violations.append(
                    f"{rel}:{ln}:1: MERMAID_DISALLOWED_TYPE: unsupported diagram type '{diagram_type}' (allowed: {', '.join(sorted(ALLOWED_MERMAID_TYPES))})"
                )
            break
        if diagram_type is None:
            violations.append(f"{rel}:{start_ln}:1: MERMAID_EMPTY: empty mermaid fenced block")
            return
        for ln, raw in items:
            s = raw.strip()
            if not s or s.startswith("%%"):
                continue
            for m in MERMAID_HTML_TAG_RE.finditer(raw):
                col = m.start() + 1
                violations.append(f"{rel}:{ln}:{col}: MERMAID_HTML_TAG: {m.group(0)}")
            if diagram_type == "flowchart" and not s.startswith(MERMAID_DIRECTIVE_PREFIXES):
                for col, excerpt in _scan_mermaid_unquoted_labels(raw):
                    violations.append(
                        f"{rel}:{ln}:{col}: MERMAID_UNQUOTED_LABEL: special characters in unquoted label {excerpt}"
                    )

    for ln, line in enumerate(lines, start=1):
        stripped = BLOCKQUOTE_PREFIX_RE.sub("", line)
        if fence_char is None:
            m = FENCE_OPEN_RE.match(stripped)
            if m:
                marker, info = m.group(1), m.group(2)
                if marker[0] == "`" and "`" in info:
                    continue
                fence_char = marker[0]
                fence_len = len(marker)
                info_tok = info.strip().split()[0].lower() if info.strip() else ""
                in_mermaid = info_tok == "mermaid"
                block_start_ln = ln
                block_lines = []
        else:
            m = FENCE_CLOSE_RE.match(stripped)
            if m and m.group(1)[0] == fence_char and len(m.group(1)) >= fence_len:
                if in_mermaid:
                    check_block(block_start_ln, block_lines)
                fence_char = None
                fence_len = 0
                in_mermaid = False
                block_lines = []
            elif in_mermaid:
                block_lines.append((ln, stripped))

    if in_mermaid:
        check_block(block_start_ln, block_lines)
    return violations


def tex_prose_lines(text: str) -> List[str]:
    t = text
    t = re.sub(
        r"\\begin\{(verbatim|lstlisting|minted|Verbatim|equation\*?|align\*?)\}.*?\\end\{\1\}",
        lambda m: blank(m.group(0)),
        t,
        flags=re.S,
    )
    # Strip '%' comments only when preceded by an even number of backslashes (handles \\% comments).
    t = re.sub(r"(?<!\\)((?:\\\\)*)(%[^\n]*)", lambda m: m.group(1) + blank(m.group(2)), t)
    t = re.sub(r"\\verb(.)(.*?)\1", lambda m: blank(m.group(0)), t)
    t = strip_brace_balanced_tex_commands(t, TEX_STRIP_COMMANDS)
    t = re.sub(r"\$\$.*?\$\$", lambda m: blank(m.group(0)), t, flags=re.S)
    t = re.sub(r"(?<!\\)\$.*?(?<!\\)\$", lambda m: blank(m.group(0)), t, flags=re.S)
    t = re.sub(r"\\\[.*?\\\]", lambda m: blank(m.group(0)), t, flags=re.S)
    t = re.sub(r"\\\(.*?\\\)", lambda m: blank(m.group(0)), t, flags=re.S)
    return t.split("\n")


def scan(rel: str, lines: Iterable[str], rules) -> List[str]:
    hits = []
    for ln, line in enumerate(lines, start=1):
        for name, pat in rules:
            for m in pat.finditer(line):
                col = m.start() + 1
                excerpt = line[max(0, m.start() - 30): m.end() + 30].strip()
                hits.append(f"{rel}:{ln}:{col}: {name}: {excerpt}")
    return hits


def scan_multiline_dishonest(rel: str, text: str) -> List[str]:
    """Catch prohibited source-log phrases wrapped across adjacent lines."""
    hits = []
    line_starts = [0]
    for idx, ch in enumerate(text):
        if ch == "\n":
            line_starts.append(idx + 1)
    for name, pat in DISHONEST_RULES:
        for m in pat.finditer(text):
            if "\n" not in m.group(0):
                continue
            pos = m.start()
            lo, hi = 0, len(line_starts) - 1
            while lo < hi:
                mid = (lo + hi + 1) // 2
                if line_starts[mid] <= pos:
                    lo = mid
                else:
                    hi = mid - 1
            ln = lo + 1
            col = pos - line_starts[lo] + 1
            excerpt = re.sub(r"\s+", " ", text[max(0, pos - 20): m.end() + 20]).strip()
            hits.append(f"{rel}:{ln}:{col}: {name}: {excerpt}")
    return hits


def main() -> int:
    root = repo_root()
    violations: List[str] = []
    checked_prose = 0
    try:
        files, tracked = list_files(root)
    except RuntimeError as exc:
        print(f"check_prose: error: {exc}", file=sys.stderr)
        return 2
    for rel in files:
        norm_rel = rel.replace("\\", "/")
        parts = norm_rel.split("/")
        if any(p in SKIP_DIRS for p in parts):
            continue
        low = norm_rel.lower()
        is_prose = low.endswith(PROSE_EXTS)
        full = os.path.join(root, rel)
        text, err = read_text(full, is_prose=is_prose)
        if err is not None:
            if rel in tracked or is_prose:
                violations.append(f"{rel}:1:1: {err}: unreadable or invalid file")
            continue
        if text is None:
            continue
        lines = text.split("\n")
        violations += scan(rel, lines, REPO_LINE_RULES)
        violations += scan_multiline_dishonest(rel, text)
        if (
            (norm_rel.startswith("scripts/") and (low.endswith(".sh") or low.endswith(".py")))
            or norm_rel.startswith("docker/")
        ):
            violations += scan(rel, lines, SCRIPT_PREFIX_RULES)
        if low.endswith(".md"):
            checked_prose += 1
            violations += scan(rel, strip_markdown_code(text), PROSE_RULES)
            violations += validate_mermaid_blocks(rel, text)
        elif low.endswith(".tex"):
            checked_prose += 1
            violations += scan(rel, tex_prose_lines(text), PROSE_RULES + TEX_EXTRA_RULES)
        elif low.endswith(".bib"):
            checked_prose += 1
            violations += scan(rel, tex_prose_lines(text), BIB_PROSE_RULES)
    for v in violations:
        print(v)
    if violations:
        print(f"check_prose: FAIL ({len(violations)} violations, {checked_prose} prose files)", file=sys.stderr)
        return 1
    print(f"check_prose: OK ({checked_prose} prose files clean)")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:  # noqa: BLE001
        print(f"check_prose: internal error: {exc}", file=sys.stderr)
        sys.exit(2)
