---
name: run-phase
description: Execute up to N consecutive unchecked steps from docs/SPEC.md (default 3) autonomously, stopping immediately on any scope, gate, or reviewer blocker.
---

# Run Phase (Bounded Autonomous Loop)

Execute up to `N` consecutive unchecked (`[ ]`) steps from `docs/SPEC.md` (default `N=3`, max `5`).

1. Read only the index and the active step section from `docs/SPEC.md`.
2. Confirm `Why` and `Touches` before editing. If a file outside `Touches` is needed, stop immediately.
3. Implement the smallest change that satisfies `Done when`, plus a regression test.
4. Run `scripts/gate-fast.sh` and the step's exact `Done when` command.
5. Commit one step per commit and mark `[x]` with the short SHA in `docs/SPEC.md`.
6. Stop immediately and report in <= 5 lines if: scope widens, `scripts/gate-fast.sh` fails twice on the same error, or `reviewer` returns `VERDICT: FINDINGS`.
