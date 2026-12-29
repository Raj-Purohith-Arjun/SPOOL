#!/usr/bin/env bash
set -uo pipefail

INPUT=$(cat)

if ! ACTIVE=$(printf '%s' "$INPUT" | python3 -c 'import json, sys
data = json.load(sys.stdin)
print("true" if data.get("stop_hook_active") else "false")
' 2>&1); then
    printf 'stop_verify.sh: failed to parse hook JSON input:\n%s\n' "$ACTIVE" >&2
    exit 2
fi
[ "$ACTIVE" = "true" ] && exit 0

ROOT="${CLAUDE_PROJECT_DIR:-$(cd "$(dirname "$0")/../.." && pwd -P)}"
if ! cd "$ROOT"; then
    printf 'stop_verify.sh: could not cd to %s\n' "$ROOT" >&2
    exit 2
fi

if ! STATUS=$(git status --porcelain -- app tests bench examples protos 2>&1); then
    printf 'stop_verify.sh: git status failed:\n%s\n' "$STATUS" >&2
    exit 2
fi
[ -z "$STATUS" ] && exit 0

OUT=$("$ROOT/scripts/gate-fast.sh" 2>&1)
CODE=$?
if [ "$CODE" -ne 0 ]; then
    printf 'Fast gate failed (scripts/gate-fast.sh). Fix before stopping:\n\n%s\n' \
        "$(printf '%s\n' "$OUT" | tail -n 40)" >&2
    exit 2
fi

exit 0
