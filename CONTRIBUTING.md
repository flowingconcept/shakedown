# Contributing to Shakedown

Thanks for helping improve Shakedown. This document is the short path to a useful PR.

## Prerequisites

- Rust **≥ 1.94.1** (workspace MSRV)
- [just](https://github.com/casey/just) recommended for local recipes
- Nightly Rust (`rustup toolchain install nightly`) and Rust 1.94.1 (`rustup toolchain install 1.94.1`) for the rustdoc and MSRV steps of `just qa`
- Docker for ignored integration / vertical smoke tests

## Before you open a PR

From the repo root:

```bash
just qa
```

That runs format check, `cargo check --workspace --all-features`, clippy with `-D warnings` (default features, all features, and live diagnostics), the docs.rs-surface rustdoc build, workspace tests, the load and Neo4j test suites, the MSRV check on Rust 1.94.1, and the crates.io packaging dry run. Workspace tests use nextest when installed.

For Cargo-only parity (same gates as `just qa`, with plain `cargo test` instead of nextest):

```bash
just qa-full
```

## Quality bar

| Check | Command |
|-------|---------|
| Format | `just fmt-check` or `cargo fmt --all -- --check` |
| Clippy | `just clippy` |
| Tests | `just test` / `cargo test --workspace` |
| Macros UI | `cargo test -p shakedown-macros` (trybuild) |

## MSRV policy

Bump `rust-version` in the workspace [`Cargo.toml`](Cargo.toml) only when a dependency floor (for example testcontainers) requires it. Document the reason in the PR and CHANGELOG.

## Adding a new integration

New engines or backends should follow the existing pattern:

1. Opt-in Cargo feature on `shakedown-rs`. `shakedown-macros` has no features: resource names in `resources = [...]` are resolved by identifier, and feature enablement stays on `shakedown-rs`.
2. Implement the async `Resource` lifecycle and bindings/helpers as appropriate.
3. Add a `tests/*_vertical.rs` (or focused integration) binary, usually `#[ignore]` when Docker is required.
4. Register the `[[test]]` target in `crates/lib/Cargo.toml` and keep `scripts/check-vertical-tests-registered.sh` green.
5. Update operator docs in `docs/operator-guide.md`.
6. Add the new feature to the `docs` feature in `crates/lib/Cargo.toml` so docs.rs, CI, and `just doc` publish it.

## Docker smoke (maintainers)

```bash
just test-shakedown-resources-smoke
```

Requires a working Docker socket. Prefer serial / low parallelism on small machines.

## API stability (0.x)

Until 1.0, breaking changes may ship in minor versions when necessary; document them in [CHANGELOG.md](CHANGELOG.md). Prefer additive, feature-gated APIs.

## License

By contributing, you agree that your contributions are licensed under the [MIT License](LICENSE).
