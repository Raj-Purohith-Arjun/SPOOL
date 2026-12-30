#!/usr/bin/env bash
# Fast inner-loop gate for SPOOL Stop hooks:
#   1. ruff check (app, tests, bench, examples)
#   2. mypy (exact Makefile paths, excluding generated gRPC stubs)
#   3. pytest on explicitly modified test_*.py files under tests/
# Full suite and proto generation run in: REDIS_URL="redis://localhost:6379/0" make verify
set -euo pipefail

root=$(python3 -c 'import os, sys; print(os.path.realpath(sys.argv[1]))' "$(dirname "$0")/..")
cd "$root"
[ -d "$root/.venv/bin" ] && PATH="$root/.venv/bin:$PATH"
export PATH
export REDIS_URL="${REDIS_URL:-redis://localhost:6379/0}"

die() { printf 'FAST GATE FAILED: %s\n' "$*" >&2; exit 1; }

python -m ruff check app/ tests/ bench/ examples/ || die "ruff"
python -m mypy app/cancel app/core app/gateway app/generation app/middleware app/producer app/sse app/store app/upstream app/grpc_server/__main__.py app/grpc_server/auth.py app/grpc_server/server.py tests/ bench/ examples/ || die "mypy"

python -c '
import pathlib, subprocess, sys

res = subprocess.run(
    ["git", "status", "--porcelain", "--", "tests"],
    capture_output=True, text=True, check=True,
)
targets = sorted({
    path
    for line in res.stdout.splitlines()
    for path in [line[3:].split(" -> ")[-1].strip()]
    if (p := pathlib.Path(path)).exists()
    and p.suffix == ".py"
    and p.name.startswith("test_")
})
if not targets:
    print("Fast gate: ruff and mypy passed. No modified test_*.py files under tests/; full suite runs in `make verify`.")
    sys.exit(0)

print("Fast gate: running modified test files:", " ".join(targets))
subprocess.run(["python", "-m", "pytest", "-q", "-x", *targets], check=True)
'
