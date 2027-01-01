#!/usr/bin/env bash
set -euo pipefail

# ZeroCDC Lean 4 Verification Gate.
# Runnable from the repository root: bash scripts/run_lean.sh

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
LEAN_DIR="${ROOT_DIR}/specs/lean"

if [ ! -d "${LEAN_DIR}" ]; then
  echo "ERROR: missing Lean directory: specs/lean" >&2
  exit 1
fi

# Locate lake binary via PATH or standard elan home (no machine-local paths).
ELAN_BIN_DIR="${ELAN_HOME:-${HOME}/.elan}/bin"
LAKE_BIN=""
if command -v lake >/dev/null 2>&1; then
  LAKE_BIN="$(command -v lake)"
elif [ -x "${ELAN_BIN_DIR}/lake" ]; then
  LAKE_BIN="${ELAN_BIN_DIR}/lake"
else
  echo "ERROR: 'lake' not found in PATH or \${ELAN_HOME:-\$HOME/.elan}/bin." >&2
  exit 1
fi

if ! command -v python3 >/dev/null 2>&1; then
  echo "ERROR: 'python3' is required for Lean token and axiom verification." >&2
  exit 1
fi

echo "==> [1/4] Scanning specs/lean for forbidden tokens (sorry, admit, axiom, unsafe, native_decide, FFI)..."
python3 - "${LEAN_DIR}" <<'PY'
import pathlib
import re
import sys

lean_dir = pathlib.Path(sys.argv[1])
lean_files = sorted(lean_dir.rglob("*.lean"))
lean_files = [
    p for p in lean_files
    if ".lake" not in p.parts and p.name != "lakefile.lean"
]

if not lean_files:
    print("ERROR: no .lean source files found under specs/lean", file=sys.stderr)
    sys.exit(1)

def strip_comments(src: str) -> str:
    out = []
    i = 0
    n = len(src)
    depth = 0
    while i < n:
        if depth == 0 and i + 1 < n and src[i:i+2] == "--":
            while i < n and src[i] != "\n":
                i += 1
            continue
        if i + 1 < n and src[i:i+2] == "/-":
            depth += 1
            i += 2
            continue
        if depth > 0 and i + 1 < n and src[i:i+2] == "-/":
            depth -= 1
            i += 2
            continue
        if depth == 0:
            out.append(src[i])
        elif src[i] == "\n":
            out.append("\n")
        i += 1
    return "".join(out)

# Raw-text scan (including comments!) enforces 0 literal sorry/admit anywhere in Lean sources.
raw_patterns = [
    ("sorry (raw)", re.compile(r"\bsorry\b")),
    ("admit (raw)", re.compile(r"\badmit\b")),
]

# Comment-stripped code scan catches axiom declarations and soundness-bypassing features.
code_patterns = [
    ("axiom declaration", re.compile(
        r"^\s*(?:@\[[^\]]*\]\s*)*(?:(?:private|protected|noncomputable)\s+)*axiom\b",
        re.MULTILINE,
    )),
    ("native proof", re.compile(r"\bnative_decide\b|\bdecide\s*\+native\b")),
    ("kernel bypass", re.compile(r"\bdebug\.skipKernelTC\b|\bsorryAx\b")),
    ("unsafe keyword", re.compile(r"\bunsafe\b")),
    ("implemented_by attribute", re.compile(r"\bimplemented_by\b")),
    ("extern attribute", re.compile(r"@\[[^\]]*\bextern\b")),
]

violations = []
for path in lean_files:
    raw = path.read_text(encoding="utf-8")
    code = strip_comments(raw)
    rel = path.relative_to(lean_dir)
    for label, pat in raw_patterns:
        for m in pat.finditer(raw):
            lineno = raw[:m.start()].count("\n") + 1
            violations.append(f"{rel}:{lineno}: forbidden {label}")
    for label, pat in code_patterns:
        for m in pat.finditer(code):
            lineno = code[:m.start()].count("\n") + 1
            violations.append(f"{rel}:{lineno}: forbidden {label}")

if violations:
    for v in violations:
        print(f"ERROR: {v}", file=sys.stderr)
    sys.exit(1)

print(f"OK: scanned {len(lean_files)} Lean files; 0 sorry/admit (including comments), 0 axiom/unsafe/native_decide/FFI.")
PY

echo "==> [2/4] Cross-checking 100% theorem coverage against ZeroCDC/AxiomAudit.lean..."
AUDIT_FILE="${LEAN_DIR}/ZeroCDC/AxiomAudit.lean"
if [ ! -f "${AUDIT_FILE}" ]; then
  echo "ERROR: missing ${AUDIT_FILE}" >&2
  exit 1
fi

python3 - "${LEAN_DIR}" "${AUDIT_FILE}" <<'PY'
import pathlib
import re
import sys

lean_dir = pathlib.Path(sys.argv[1])
audit_file = pathlib.Path(sys.argv[2])

def strip_comments(src: str) -> str:
    out = []
    i = 0
    n = len(src)
    depth = 0
    while i < n:
        if depth == 0 and i + 1 < n and src[i:i+2] == "--":
            while i < n and src[i] != "\n":
                i += 1
            continue
        if i + 1 < n and src[i:i+2] == "/-":
            depth += 1
            i += 2
            continue
        if depth > 0 and i + 1 < n and src[i:i+2] == "-/":
            depth -= 1
            i += 2
            continue
        if depth == 0:
            out.append(src[i])
        elif src[i] == "\n":
            out.append("\n")
        i += 1
    return "".join(out)

src_files = sorted(
    p for p in (lean_dir / "ZeroCDC").rglob("*.lean")
    if p.name != "AxiomAudit.lean"
)
if not src_files:
    print("ERROR: no Lean module files found under specs/lean/ZeroCDC/", file=sys.stderr)
    sys.exit(1)

declared = []
for path in src_files:
    code = strip_comments(path.read_text(encoding="utf-8"))
    ns_stack = []
    for line in code.splitlines():
        s = line.strip()
        m_ns = re.match(r"^namespace\s+([A-Za-z0-9_.]+)\b", s)
        if m_ns:
            ns_stack.append(m_ns.group(1))
            continue
        m_end = re.match(r"^end\s+([A-Za-z0-9_.]+)\b", s)
        if m_end:
            if ns_stack and ns_stack[-1] == m_end.group(1):
                ns_stack.pop()
            continue
        m_thm = re.match(
            r"^(?:@\[[^\]]*\]\s*)*(?:(?:private|protected|noncomputable)\s+)*(?:theorem|lemma)\s+([A-Za-z0-9_.']+)",
            s,
        )
        if m_thm:
            name = m_thm.group(1)
            full = ".".join(ns_stack + [name]) if ns_stack else name
            declared.append(full)

audit_code = strip_comments(audit_file.read_text(encoding="utf-8"))
audited = re.findall(r"^\s*#print\s+axioms\s+([A-Za-z0-9_.']+)", audit_code, re.MULTILINE)

if len(audited) != len(set(audited)):
    dups = sorted({t for t in audited if audited.count(t) > 1})
    print(f"ERROR: duplicate #print axioms entries in AxiomAudit.lean: {dups}", file=sys.stderr)
    sys.exit(1)

declared_set = set(declared)
audited_set = set(audited)

missing = sorted(declared_set - audited_set)
extra = sorted(audited_set - declared_set)

if missing:
    print(f"ERROR: theorems declared in specs/lean/ZeroCDC/*.lean but MISSING from AxiomAudit.lean ({len(missing)}):", file=sys.stderr)
    for t in missing:
        print(f"  - {t}", file=sys.stderr)
    sys.exit(1)

if extra:
    print(f"ERROR: stale #print axioms entries in AxiomAudit.lean not matching any declared theorem ({len(extra)}):", file=sys.stderr)
    for t in extra:
        print(f"  - {t}", file=sys.stderr)
    sys.exit(1)

required_witnesses = [
    "ZeroCDC.ReadOnly.Example.inhabited_service",
    "ZeroCDC.ReadOnly.Mirror.inhabited_mirror",
    "ZeroCDC.ReadOnly.Example.shared_recovery",
    "ZeroCDC.ReadOnly.Example.service_without_quiet",
]
for w in required_witnesses:
    if w not in audited_set:
        print(f"ERROR: required inhabitation witness missing from audit: {w}", file=sys.stderr)
        sys.exit(1)

print(f"OK: exact theorem coverage match ({len(declared_set)}/{len(declared_set)} theorems audited, including the inhabitation witnesses).")
PY

# Change into specs/lean so elan always honors specs/lean/lean-toolchain regardless of caller cwd.
cd "${LEAN_DIR}"

echo "==> [3/4] Building Lean 4 library (lake build)..."
"${LAKE_BIN}" build

echo "==> [4/4] Auditing #print axioms across all declared theorems..."
AUDIT_OUT="$("${LAKE_BIN}" env lean ZeroCDC/AxiomAudit.lean 2>&1)"
printf '%s\n' "${AUDIT_OUT}"

python3 - "${AUDIT_FILE}" "${AUDIT_OUT}" <<'PY'
import pathlib
import re
import sys

audit_file = pathlib.Path(sys.argv[1])
audit_out = sys.argv[2]

expected = re.findall(r"^\s*#print\s+axioms\s+([A-Za-z0-9_.']+)", audit_file.read_text(encoding="utf-8"), re.MULTILINE)
if not expected:
    print("ERROR: no #print axioms statements found in AxiomAudit.lean", file=sys.stderr)
    sys.exit(1)

allowed = {"propext", "Classical.choice", "Quot.sound"}
seen = set()

pat_deps = re.compile(r"^'([^']+)'\s+depends on axioms:\s+\[(.*)\]$")
pat_none = re.compile(r"^'([^']+)'\s+does not depend on any axioms$")

logical_lines = []
for raw_line in audit_out.splitlines():
    if (
        logical_lines
        and raw_line[:1].isspace()
        and logical_lines[-1].startswith("'")
        and "depends on axioms: [" in logical_lines[-1]
        and not logical_lines[-1].endswith("]")
    ):
        logical_lines[-1] = logical_lines[-1] + " " + raw_line.strip()
    else:
        stripped = raw_line.strip()
        if stripped:
            logical_lines.append(stripped)

for line in logical_lines:
    m_none = pat_none.match(line)
    if m_none:
        seen.add(m_none.group(1))
        continue
    m_deps = pat_deps.match(line)
    if m_deps:
        thm = m_deps.group(1)
        ax_list = [a.strip() for a in m_deps.group(2).split(",") if a.strip()]
        bad = [a for a in ax_list if a not in allowed]
        if bad:
            print(f"ERROR: theorem '{thm}' depends on disallowed axioms: {bad}", file=sys.stderr)
            sys.exit(1)
        seen.add(thm)
        continue
    print(f"ERROR: unexpected output from AxiomAudit.lean: {line}", file=sys.stderr)
    sys.exit(1)

missing = [t for t in expected if t not in seen]
if missing:
    print(f"ERROR: missing axiom audit output for theorems: {missing}", file=sys.stderr)
    sys.exit(1)

current = sum(t.startswith("ZeroCDC.ReadOnly.") for t in expected)
print(f"OK: verified {len(seen)}/{len(expected)} theorems depend strictly on subsets of {sorted(allowed)}.")
print(f"Named results by scope: {current} read-only.")
PY

echo "PASS: Lean 4 build and exhaustive axiom audit succeeded cleanly."
