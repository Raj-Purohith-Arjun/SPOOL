# Changelog

Notable changes to this project are recorded here.

## [0.1.0] - Unreleased

First release.

### Added

- Resumable SSE streaming from an append-only Redis Stream log, using `Last-Event-ID`.
- Coalescing of duplicate and retry requests onto a live generation, with fan-out to many readers.
- Deferred cancellation when the last subscriber leaves, and immediate cancellation on explicit stop.
- Synthetic, Gemini and Groq upstream adapters.
- HTTP and gRPC front-ends with optional API key authentication and a per-replica stream limit.
- `/healthz` liveness and `/readyz` readiness endpoints.
- Container image on GHCR for `linux/amd64` and `linux/arm64`.
- `make bench` for reproducible benchmark runs.
