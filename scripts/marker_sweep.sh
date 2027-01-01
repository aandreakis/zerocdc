#!/usr/bin/env bash
# All marker writes belong to this disposable comparison project.
set -euo pipefail
umask 077
for tool in python3 docker; do command -v "$tool" >/dev/null; done
[[ -f scripts/marker_sweep.py && -f docker/compose.yaml ]] || { echo "Run from the repository root" >&2; exit 2; }
export ZCDC_FIXTURE=markers
mkdir -p .local
mkdir .local/markers.lock
if [[ -e .local/markers-project ]]; then
  rmdir .local/markers.lock
  echo "Existing marker fixture" >&2
  exit 1
fi
cleanup() {
  if [[ -e .local/markers-project ]]; then bash scripts/demo.sh down >&2; fi
  rmdir .local/markers.lock
}
trap cleanup EXIT
bash scripts/demo.sh up >&2
docker info --format '{"docker_cpus":{{.NCPU}},"docker_memory_bytes":{{.MemTotal}},"docker_arch":"{{.Architecture}}","docker_version":"{{.ServerVersion}}"}'
python3 -B scripts/marker_sweep.py "$@"
