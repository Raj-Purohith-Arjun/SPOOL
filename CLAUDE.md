@AGENTS.md

## Claude-Specific Mode & Verification Split
- **Fast inner loop (auto-run by Stop hook):** `scripts/gate-fast.sh` (ruff + mypy + modified `test_*.py` files).
- **Full pre-push gate:** `REDIS_URL="redis://localhost:6379/0" make verify` (proto + ruff + mypy + full pytest).
- Active step contracts live in `docs/SPEC.md`; recurring tool/agent gotchas live in `docs/learnings.md`.
- Never hand-edit `app/grpc_server/generated/**` (run `make proto`), `.env*`, or `tests/holdout/**`.
- Use `/clear` between unrelated milestones and report blockers only (<= 5 lines).
