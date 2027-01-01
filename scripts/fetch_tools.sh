#!/usr/bin/env bash
# ZeroCDC Phase B Tool Fetcher
# Downloads or installs the pinned public TLA+ tools archive (.tools/tla2tools.jar)
# and verifies its SHA-256 digest.
# Must be invoked from the repository root: bash scripts/fetch_tools.sh

set -euo pipefail

if [ ! -f "Cargo.toml" ] || [ ! -d "scripts" ]; then
    echo "ERROR: Must be run from the repository root (Cargo.toml or scripts/ not found)." >&2
    exit 1
fi

TLA_DIR=".tools"
TLA_JAR="${TLA_DIR}/tla2tools.jar"
EXPECTED_SHA256="b6cd3c359d6b9f5ee8af6699fb8e0e87606cbbff644954fbe79fd8f4b68da6f7"
DEFAULT_URL="https://github.com/tlaplus/tlaplus/releases/download/v1.8.0/tla2tools.jar"
USER_URL_OVERRIDE="${TLA_TOOLS_URL:-}"
TLA_URL="${USER_URL_OVERRIDE:-${DEFAULT_URL}}"
OFFLINE_BUNDLE_JAR="bundle_extras/tools/tla2tools.jar"

compute_sha256() {
    local file="$1"
    if command -v shasum >/dev/null 2>&1; then
        shasum -a 256 "$file" | awk '{ print $1 }'
    elif command -v sha256sum >/dev/null 2>&1; then
        sha256sum "$file" | awk '{ print $1 }'
    else
        echo "ERROR: Neither shasum nor sha256sum is installed." >&2
        return 1
    fi
}

if [ -f "$TLA_JAR" ]; then
    actual_sha="$(compute_sha256 "$TLA_JAR")"
    if [ "$actual_sha" = "$EXPECTED_SHA256" ]; then
        echo "[OK] $TLA_JAR already present and verified (SHA-256: $actual_sha)"
        exit 0
    fi
    echo "ERROR: Existing $TLA_JAR failed SHA-256 verification." >&2
    echo "  expected: $EXPECTED_SHA256" >&2
    echo "  actual:   $actual_sha" >&2
    echo "Remove $TLA_JAR and re-run bash scripts/fetch_tools.sh." >&2
    exit 1
fi

tmp_jar=""
staged_jar=""
cleanup() {
    if [ -n "$tmp_jar" ]; then
        rm -f "$tmp_jar"
    fi
    if [ -n "$staged_jar" ]; then
        rm -f "$staged_jar"
    fi
}
trap cleanup EXIT

install_verified_file() {
    local src="$1"
    local sha="$2"
    local origin="$3"
    mkdir -p "$TLA_DIR"
    staged_jar="${TLA_JAR}.tmp.$$"
    cp "$src" "$staged_jar"
    mv -f "$staged_jar" "$TLA_JAR"
    staged_jar=""
    echo "[OK] Installed $TLA_JAR from ${origin} (SHA-256: $sha)"
}

try_offline_bundle() {
    local strict="$1"
    if [ ! -f "$OFFLINE_BUNDLE_JAR" ]; then
        if [ "$strict" = "1" ]; then
            echo "ERROR: TLA_TOOLS_OFFLINE=1 set, but ${OFFLINE_BUNDLE_JAR} is missing." >&2
            exit 1
        fi
        return 1
    fi
    local bundle_sha
    bundle_sha="$(compute_sha256 "$OFFLINE_BUNDLE_JAR")"
    if [ "$bundle_sha" != "$EXPECTED_SHA256" ]; then
        if [ "$strict" = "1" ]; then
            echo "ERROR: Offline bundle ${OFFLINE_BUNDLE_JAR} failed SHA-256 verification." >&2
            echo "  expected: $EXPECTED_SHA256" >&2
            echo "  actual:   $bundle_sha" >&2
            exit 1
        fi
        echo "WARN: ${OFFLINE_BUNDLE_JAR} SHA-256 mismatch (got ${bundle_sha}); skipping offline bundle." >&2
        return 1
    fi
    install_verified_file "$OFFLINE_BUNDLE_JAR" "$bundle_sha" "$OFFLINE_BUNDLE_JAR"
    return 0
}

# 1. Explicit offline mode: strictly use verified bundle_extras/tools/tla2tools.jar.
if [ "${TLA_TOOLS_OFFLINE:-0}" = "1" ]; then
    echo "Installing pinned tla2tools.jar offline from ${OFFLINE_BUNDLE_JAR}..."
    try_offline_bundle 1
    exit 0
fi

# 2. Automatic offline bundle check BEFORE attempting curl (unless user explicitly overrode TLA_TOOLS_URL).
if [ -z "$USER_URL_OVERRIDE" ] && [ -f "$OFFLINE_BUNDLE_JAR" ]; then
    echo "Found archived ${OFFLINE_BUNDLE_JAR}; verifying SHA-256 before network download..."
    if try_offline_bundle 0; then
        exit 0
    fi
fi

# 3. Network download (honoring TLA_TOOLS_URL override), with automatic fallback to verified offline bundle.
if ! command -v curl >/dev/null 2>&1; then
    echo "WARN: curl is not installed; checking ${OFFLINE_BUNDLE_JAR} fallback..." >&2
    if try_offline_bundle 0; then
        exit 0
    fi
    echo "ERROR: curl is required to download $TLA_JAR and no verified ${OFFLINE_BUNDLE_JAR} is present." >&2
    exit 1
fi

tmp_jar="$(mktemp)"
echo "Downloading pinned tla2tools.jar from ${TLA_URL}..."
if ! curl -fsSL -o "$tmp_jar" "$TLA_URL"; then
    echo "WARN: Download from ${TLA_URL} failed." >&2
    if try_offline_bundle 0; then
        exit 0
    fi
    echo "ERROR: Failed to download $TLA_JAR from ${TLA_URL} and no verified ${OFFLINE_BUNDLE_JAR} is available." >&2
    exit 1
fi

actual_sha="$(compute_sha256 "$tmp_jar")"
if [ "$actual_sha" != "$EXPECTED_SHA256" ]; then
    echo "WARN: Downloaded archive SHA-256 mismatch (upstream v1.8.0 is a rolling pre-release)." >&2
    echo "  expected: $EXPECTED_SHA256" >&2
    echo "  actual:   $actual_sha" >&2
    if try_offline_bundle 0; then
        exit 0
    fi
    echo "ERROR: Archive SHA-256 mismatch and no verified ${OFFLINE_BUNDLE_JAR} fallback is present." >&2
    echo "HINT: Provide a matching archive via TLA_TOOLS_URL=<url> or stage it at ${OFFLINE_BUNDLE_JAR}." >&2
    exit 1
fi

install_verified_file "$tmp_jar" "$actual_sha" "$TLA_URL"
