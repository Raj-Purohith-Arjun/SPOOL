# Contributing

Thanks for helping. Read [AGENTS.md](AGENTS.md) first: it lists the project's scope, what it
deliberately does not build, and the code conventions.

## Local setup

You need Python 3.11+ and a Redis server on `redis://localhost:6379/0`. The command below starts
one with Docker. With a newer Python, use its command in place of `python3.11`.

```bash
python3.11 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
make proto                  # gRPC stubs are not committed; mypy needs them
docker compose up -d redis
```

## Verify your change

```bash
scripts/gate-fast.sh                               # ruff, mypy, modified test_*.py files
REDIS_URL="redis://localhost:6379/0" make verify   # proto, ruff, mypy, full test suite
```

Run `make verify` before pushing. It must pass with **0 skipped** tests: the live-Redis tests skip
when Redis is unreachable, and a skipped test does not count as a pass.

## Workflow

- **Test first.** Write the test, see it fail, then make it pass.
- **Respect the invariants** (I1–I9) in [docs/invariants.md](docs/invariants.md). If your change
  could affect one, name it in the pull request and point at the test that covers it.
- **Keep diffs focused:** one concern per pull request. Propose a split above about 200 changed lines.
- Ask before adding a dependency.
- Do not hand-edit `app/grpc_server/generated/`; `make proto` writes it.

Active work is described in [docs/SPEC.md](docs/SPEC.md).

## Benchmarks

With Redis running:

```bash
REDIS_URL="redis://localhost:6379/0" make bench
```

Results go to `bench/out/`, and the last output is a Markdown table row for your machine. See
[docs/benchmarks/README.md](docs/benchmarks/README.md) for what it measures. You can share a run
through the "Submit Benchmark Results" issue form.

## Security

Do not report vulnerabilities in public issues. See [SECURITY.md](SECURITY.md).
