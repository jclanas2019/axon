# Example: embed the runtime (Rust)

Depend on the `axon` library crate and mount your own endpoints alongside the
gateway. Useful when Axon is one component inside a larger Rust service.

```bash
cargo run            # serves Axon's routes plus a custom /version
```

Key entry points: `axon::Config`, `axon::bootstrap`, `axon::build_router`,
`axon::run`.
