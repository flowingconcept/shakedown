# Shakedown

**A Rust testing harness that produces the evidence your team can replay.**

Shakedown runs realistic scenarios against real databases, message buses, and services. Each scenario goes through the same lifecycle (provision, readiness, seed, run, assert, teardown), gets its own isolated slice of the infrastructure, and leaves a failure timeline you can replay in CI when something breaks.

Compared with `testcontainers` + `tokio::test`:

- **Lifecycle:** `#[shakedown::test]` provisions, waits for readiness, seeds, runs, and tears down for you, instead of hand-rolling container setup in every test.
- **Per-scenario isolation:** scenarios share one container per engine but get their own database, topic prefix, queue, or namespace.
- **Replayable evidence:** a failed scenario writes a timeline of application and infrastructure events to `target/shakedown/timelines/`.

## Install

The package is **`shakedown-rs`** (the `shakedown` name on crates.io belongs to an unrelated project). Its library crate is named **`shakedown`**, so code uses `use shakedown::…` and `#[shakedown::test]`.

```sh
cargo add --dev shakedown-rs --features sqlite
cargo add --dev tokio --features macros,rt-multi-thread
```

```toml
[dev-dependencies]
shakedown-rs = { version = "0.1", features = ["sqlite"] }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

Requires Rust 1.94.1 or newer. Docker is only needed for container-backed features.

## Quick start (no Docker)

Put this in `tests/quick_start.rs`. `ignore = false` matters: a non-empty `resources = [...]` list marks the test `#[ignore]` by default, which suits Docker-backed engines but would skip this SQLite test.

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

The signature uses `shakedown::Context` directly; the macro resolves the type itself, so a `use shakedown::Context;` import would be unused.

## Failure timelines

Return `Result` from the scenario and use `?`. When the scenario returns `Err`, Shakedown prints a timeline to stderr and writes `target/shakedown/timelines/<scenario>.json`. A `panic!` or a failed `expect` aborts the scenario before that happens, so no timeline is written.

```rust
#[shakedown::test(resources = [Sqlite], ignore = false)]
async fn missing_row(ctx: &mut shakedown::Context) -> Result<(), shakedown::ShakedownError> {
    let db = ctx.sqlite()?;
    db.execute("CREATE TABLE items (id TEXT PRIMARY KEY)", ()).await?;
    db.assert_row_exists("SELECT 1 FROM items WHERE id = ?1", ("missing",))
        .await?;
    Ok(())
}
```

```text
FAILURE TIMELINE — missing_row (Scenario error: Scenario assertion error: assert_row_exists: query returned no rows)

--- Events (chronological) ---
T+0s  [lifecycle]  lifecycle  | [INFO] Starting provision phase
...
T+0s  [lifecycle]  lifecycle  | [ERROR] Assert phase outcome: Scenario error: Scenario assertion error: assert_row_exists: query returned no rows
T+0s  [lifecycle]  lifecycle  | [INFO] Starting teardown phase
```

## Cargo features

Default features enable `mock-services` only. Enable just what your scenarios use.

| Feature | Enables | Docker |
|---------|---------|--------|
| `mock-services` (default) | HTTP mock services | No |
| `grpc`, `tcp-mock-services`, `udp-mock-services` | gRPC, TCP, and UDP mock services | No |
| `sqlite` | In-memory SQLite per scenario, `ctx.sqlite()` | No |
| `duckdb` | In-process DuckDB per scenario, `ctx.duckdb()` | No |
| `sqlx` | `sqlx` pools and migrations for `postgres` / `sqlite` | Depends on engine |
| `outbox` | Outbox row assertions and publication verifiers | Depends on engine |
| `load` | Load profiles, metrics assertions, baselines | No |
| `postgres`, `mariadb`, `mysql` | Relational databases | Yes |
| `redis`, `valkey`, `mongodb`, `nats`, `rabbitmq` | Caches, documents, brokers | Yes |
| `neo4j` | Neo4j (Community by default) | Yes |
| `elasticsearch`, `opensearch`, `qdrant`, `weaviate` | Search and vector stores | Yes |
| `influxdb`, `timescaledb` | Time-series databases | Yes |
| `kafka` | Kafka broker | Yes |
| `kafka-cluster`, `postgres-cluster`, `rabbitmq-cluster`, `redis-sentinel`, `mongodb-cluster` | Multi-node topologies (each implies its engine) | Yes |
| `cluster` | Shared network and control plane for cluster features | Yes |
| `fault-injection` | Network faults through Toxiproxy | Yes |
| `services` | Build and configure services under test | Yes |
| `diagnostics` | Docker container logs, events, and stats (implied by Docker-backed features) | Yes |
| `no-diagnostics` | Disable the Docker diagnostics client | No |

## Running tests

Ignored tests (Docker-backed scenarios, and resource tests without `ignore = false`) do not run in plain `cargo test`. Enable features in `Cargo.toml`, then:

```sh
cargo test                        # skips #[ignore] tests
cargo test -- --include-ignored   # also runs ignored tests (needs Docker for container-backed ones)
```

From the command line, name the package: `cargo test --features shakedown-rs/sqlite`.

## Documentation

- [API reference](https://docs.rs/shakedown-rs)
- [Macros: `#[shakedown::test]` and `#[shakedown::faulty_test]`](https://github.com/flowingconcept/shakedown/blob/master/crates/macros/README.md)
- [Adopting Shakedown in CI](https://github.com/flowingconcept/shakedown/blob/master/docs/adopting-in-ci.md)
- [Operator guide: engines, helpers, outbox, services, diagnostics](https://github.com/flowingconcept/shakedown/blob/master/docs/operator-guide.md)
- [Repository README](https://github.com/flowingconcept/shakedown#readme)

## License

MIT
