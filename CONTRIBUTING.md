# Contributing

Thanks for your interest in Axon.

## Development

```bash
make setup     # env + toolchains
make test      # rust + python tests
make lint      # fmt/clippy + ruff/mypy
make run-rust  # run the gateway locally
make run-worker
```

## Ground rules

- Every change keeps `make test` and `make lint` green.
- New behaviour ships with tests. Rust logic that has OTP semantics belongs in a
  unit-testable state type; connection behaviour goes in an integration test.
- Keep the message contract (`schemas/axon-event.schema.json`) authoritative;
  update it and both runtimes together.
- Conventional-commit style messages are appreciated (`feat:`, `fix:`, `docs:`).

## Pull requests

Small, focused PRs. Describe the user-facing effect and how you verified it.
