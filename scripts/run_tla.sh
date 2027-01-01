#!/usr/bin/env bash
set -euo pipefail
export TLC_WORKERS="${TLC_WORKERS:-1}" TLC_MUT_JOBS="${TLC_MUT_JOBS:-1}"
exec python3 scripts/check_tla.py "$@"
