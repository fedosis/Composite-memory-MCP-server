#!/usr/bin/env bash
# Run the CMMS test suite the way the tests expect to be run.
#
# Two things the suite needs and the ambient shell does not provide:
#   * HOME, TMPDIR and HERMES_HOME inside one scratch root — tests/test_runtime_lifecycle.py
#     asserts this in an autouse fixture and refuses any ambient ~/.hermes read;
#   * PYTHONPATH at the repository root — several gateway tests re-exec a child
#     process that does `from tests.gateway... import ...`.
#
# Usage:
#   ./scripts/run-tests.sh                 # whole suite
#   ./scripts/run-tests.sh tests/test_x.py # one file, all extra args passed through

set -euo pipefail

REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PY="$REPO/.venv/bin/python"
[ -x "$PY" ] || { echo "no venv at $REPO/.venv (run: uv venv .venv && uv pip install -e '.[dev]' greenlet)" >&2; exit 1; }

SCRATCH="$(mktemp -d "${TMPDIR:-/tmp}/cmms-tests.XXXXXX")"
mkdir -p "$SCRATCH/tmp" "$SCRATCH/home/.hermes"
cleanup() { [ "${KEEP_SCRATCH:-0}" = "1" ] || rm -rf "$SCRATCH"; }
trap cleanup EXIT

ARGS=("$@")
[ ${#ARGS[@]} -eq 0 ] && ARGS=(tests/)

if [[ ${GITHUB_ACTIONS:-} == true && ${GITHUB_JOB:-} == unit-tests ]]; then
  export PYTHONUNBUFFERED=1
  ARGS+=(-vvv -o faulthandler_timeout=120)
fi

cd "$REPO"
exec env \
  HOME="$SCRATCH/home" \
  TMPDIR="$SCRATCH/tmp" \
  HERMES_HOME="$SCRATCH/home/.hermes" \
  PYTHONPATH="$REPO/src:$REPO" \
  "$PY" -m pytest "${ARGS[@]}" -q --tb=short -p no:randomly
