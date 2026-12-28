# Shakedown

[![CI](https://github.com/flowingconcept/shakedown/actions/workflows/ci.yml/badge.svg)](https://github.com/flowingconcept/shakedown/actions)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

**A Rust testing harness that produces the evidence your team can replay.**

Shakedown runs realistic scenarios against real databases, message buses, and services, declared with `#[shakedown::test]`. Start without Docker (`sqlite`, `duckdb`, mocks) and opt into container-backed stacks through Cargo features.

Compared with `testcontainers` + `tokio::test`:

- **Lifecycle:** `#[shakedown::test]` provisions, waits for readiness, seeds, runs, and tears down for you.
- **Per-scenario isolation:** scenarios share one container per engine but get their own database, topic prefix, queue, or namespace.
- **Replayable evidence:** a failed scenario writes a timeline of application and infrastructure events to `target/shakedown/timelines/`.

## Requirements

| Requirement | Notes |
|-------------|-------|
| Rust 1.94.1 or newer | Workspace MSRV (`rust-version`) |
| Docker | Only for container-backed features (Kafka, Postgres, Redis, …) |
| Tokio | `#[shakedown::test]` expands to `#[tokio::test]`; add `tokio` with `macros` and `rt-multi-thread` |

## Quick start (no Docker)

The package is **`shakedown-rs`** (the `shakedown` name on crates.io belongs to an unrelated project). Its library crate is named **`shakedown`**, so code uses `use shakedown::…` and `#[shakedown::test]`.

```toml
[dev-dependencies]
shakedown-rs = { version = "0.1", features = ["sqlite"] }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

`tests/quick_start.rs`. `ignore = false` matters: a non-empty `resources = [...]` list marks the test `#[ignore]` by default, which suits Docker-backed engines but would skip this SQLite test.

```rust
#[shakedown::test(resources = [Sqlite], ignore = false)]
async fn quick_start(ctx: &mut shakedown::Context) -> Result<(), shakedown::ShakedownError> {
    let db = ctx.sqlite()?;
    db.execute(
        "CREATE TABLE items (id TEXT PRIMARY KEY, name TEXT NOT NULL)",
        (),
    )
    .await?;
    db.execute("INSERT INTO items (id, name) VALUES (?1, ?2)", ("1", "widget"))
        .await?;
    db.assert_row_count("SELECT * FROM items WHERE name = ?1", ("widget",), 1)
        .await?;
    Ok(())
}
```

```sh
cargo test
```

Without the `sqlite` feature, `resources = [Fake]` with `ignore = false` gives a scenario with no external dependency.

## Failure timelines

Return `Result` from the scenario and use `?`. When the scenario returns `Err`, Shakedown prints a timeline to stderr and writes `target/shakedown/timelines/<scenario>.json`. A `panic!` or a failed `expect` aborts the scenario before that happens, so no timeline is written.

```text
FAILURE TIMELINE — missing_row (Scenario error: Scenario assertion error: assert_row_exists: query returned no rows)

--- Events (chronological) ---
T+0s  [lifecycle]  lifecycle  | [INFO] Starting provision phase
...
T+0s  [lifecycle]  lifecycle  | [ERROR] Assert phase outcome: Scenario error: Scenario assertion error: assert_row_exists: query returned no rows
T+0s  [lifecycle]  lifecycle  | [INFO] Starting teardown phase
```

## Cargo features

| Stack | Features |
|-------|----------|
| SQL only, no Docker | `sqlite` or `duckdb` |
| Postgres | `postgres` (`sqlx` for the migrator) |
| Kafka with HTTP mocks and a service under test | `kafka`, `mock-services`, `services` |
| Clusters, faults, load | `kafka-cluster`, `postgres-cluster`, `rabbitmq-cluster`, `redis-sentinel`, `mongodb-cluster`, `fault-injection`, `load` |

The full table is in the [crate README](crates/lib/README.md#cargo-features).

## Adopting in CI

Enable features in your `Cargo.toml`, then keep a fast job on every push and a Docker job for ignored integration tests:

```yaml
jobs:
  fast:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: dtolnay/rust-toolchain@stable
      - run: cargo test   # sqlite / mock-services scenarios with ignore = false

  docker:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: dtolnay/rust-toolchain@stable
      - run: cargo test -- --include-ignored
```

Neither `cargo test` nor nextest runs `#[ignore]` tests unless you ask (`-- --include-ignored` or `--run-ignored all`). See [Adopting in CI](docs/adopting-in-ci.md).

## Documentation

- [API reference](https://docs.rs/shakedown-rs)
- [Crate README](crates/lib/README.md): install, quick start, Cargo features
- [Macros](crates/macros/README.md): `#[shakedown::test]` and `#[shakedown::faulty_test]`
- [Operator guide](docs/operator-guide.md): engines, helpers, outbox, services, diagnostics, workspace test commands
- [Documentation index](docs/README.md)
- [Example](crates/examples/examples/service_with_mock.rs): Postgres + Kafka + mock + service under test (Docker)

## Stability (0.x)

Until 1.0, minor versions may include breaking changes, documented in [CHANGELOG.md](CHANGELOG.md).

## Repository layout

| Path | Role |
|------|------|
| `crates/lib` | package `shakedown-rs`, library crate `shakedown` |
| `crates/macros` | `#[shakedown::test]` and related procedural macros |
| `crates/examples` | Runnable adoption scenarios (not published to crates.io) |

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). Security reports: [SECURITY.md](SECURITY.md).

Licensed under the [MIT License](LICENSE).
