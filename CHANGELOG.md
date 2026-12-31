# Changelog

Notable changes to this project are recorded here.

## [0.1.0] - 2026-12-30

First release.

### Added

- Resumable SSE streaming from an append-only Redis Stream log, using `Last-Event-ID`.
- Coalescing of duplicate and retry requests onto a live generation, with fan-out to many readers.
- Deferred cancellation when the last subscriber leaves, and immediate cancellation on explicit stop.
- Synthetic, Gemini and Groq upstream adapters.
- HTTP and gRPC front-ends with optional API key authentication and a per-replica stream limit.
- `/healthz` liveness and `/readyz` readiness endpoints.
- A reaper that fails orphaned generations and finishes overdue drains.
- Bounded shutdown that marks this replica's unfinished generations `FAILED`.
- Container image on GHCR for `linux/amd64` and `linux/arm64`, published as `edge` and commit SHA
  from `main`, and as version and `latest` from `v*` tags.
- `make bench` for reproducible benchmark runs.
- Contributor guide, security policy, and issue and pull request templates.

### Fixed

Found and fixed during development, before this first release.

- Live subscribers aging out of the registry on long, steady streams.
- Final tokens being dropped before the terminal frame.
- Drain timers expiring a generation early, or being lost with a crashed replica.
- Producers hanging after their last token.
- Text containing `U+2028`, `U+2029` or `U+0085` being split, and gRPC reporting a failed
  generation as complete.
- The producer lease not being released when shutdown cancelled its cleanup.
