set shell := ["bash", "-eu", "-o", "pipefail", "-c"]

default: help

# Show available recipes.
help:
  @just --list

# Install cargo-nextest locally (recommended for faster test runs).
install-nextest:
  cargo install cargo-nextest --locked

# ----------------------------
# Core quality loop
# ----------------------------

fmt:
  cargo fmt --all

fmt-check:
  cargo fmt --all -- --check

check:
  cargo check --workspace

clippy:
  cargo clippy --workspace --all-targets -- -D warnings

# Workspace tests: uses **nextest** when `cargo-nextest` is on PATH; otherwise plain `cargo test`.
# For Cargo parity without nextest, use `just test-workspace`.
test:
  if command -v cargo-nextest >/dev/null 2>&1; then \
    cargo nextest run --workspace; \
  else \
    echo "cargo-nextest not installed; run 'just install-nextest' for faster runs. Falling back to cargo test --workspace." >&2; \
    cargo test --workspace; \
  fi

clippy-all-features:
  cargo clippy --workspace --all-targets --all-features -- -D warnings

clippy-diagnostics:
  cargo clippy -p shakedown-rs --all-targets --features kafka -- -D warnings

check-all-features:
  cargo check --workspace --all-features

doc:
  RUSTDOCFLAGS="-D warnings --cfg docsrs" cargo +nightly doc -p shakedown-rs --no-deps --features "grpc,tcp-mock-services,udp-mock-services,diagnostics,kafka,kafka-cluster,postgres,postgres-cluster,mariadb,mysql,sqlite,sqlx,duckdb,outbox,rabbitmq,rabbitmq-cluster,fault-injection,redis,valkey,redis-sentinel,mongodb,mongodb-cluster,nats,neo4j,elasticsearch,opensearch,qdrant,weaviate,influxdb,timescaledb,cluster,services,load"
  RUSTDOCFLAGS="-D warnings --cfg docsrs" cargo +nightly doc -p shakedown-macros --no-deps --all-features

msrv:
  cargo +1.88 check --workspace --all-features

package:
  cargo package --list --allow-dirty -p shakedown-macros | grep -qx LICENSE
  cargo package --list --allow-dirty -p shakedown-rs | grep -qx LICENSE
  cargo package --workspace --exclude shakedown-examples --allow-dirty

test-neo4j-lib:
  cargo test -p shakedown-rs --features neo4j --lib

qa: fmt-check check-all-features clippy clippy-all-features clippy-diagnostics doc test test-load test-neo4j-lib msrv package

# Same gates as `qa`, with plain `cargo test` instead of nextest.
qa-full: fmt-check check-all-features clippy clippy-all-features clippy-diagnostics doc test-workspace test-load-cargo test-neo4j-lib msrv package

# Load feature tests with plain `cargo test` (no nextest), for `qa-full`.
test-load-cargo:
  cargo test -p shakedown-rs --features load

# ----------------------------
# Workspace test runs (all crates: lib, macros)
# ----------------------------

# Same as `cargo test --workspace` (always plain Cargo). Use `just test` if you want nextest when installed.
test-workspace:
  cargo test --workspace

# Every optional `shakedown` module at once. Enables `no-diagnostics`, so bollard diagnostics tests are not compiled.
test-workspace-all-features:
  cargo test --workspace --all-features

# Every `crates/lib/tests/*_vertical.rs` file must have `name = "<stem>"` under [[test]] in crates/lib/Cargo.toml.
check-vertical-tests-registered:
  bash scripts/check-vertical-tests-registered.sh

# All `crates/lib/tests/*_vertical.rs` targets (Docker for most engines; nextest if installed). Kafka/Rabbit use `macro_kafka` / `helpers_rabbit`, not included here.
test-shakedown-resources-smoke:
  #!/usr/bin/env bash
  set -euo pipefail
  vertical_tests=()
  for f in crates/lib/tests/*_vertical.rs; do
    [[ -e "$f" ]] || continue
    vertical_tests+=(--test "$(basename "$f" .rs)")
  done
  if (( ${#vertical_tests[@]} == 0 )); then
    echo "no crates/lib/tests/*_vertical.rs" >&2
    exit 1
  fi
  if command -v cargo-nextest >/dev/null 2>&1; then
    cargo nextest run -p shakedown-rs --all-features \
      -E 'binary(/vertical/)' \
      --run-ignored all
  else
    echo "cargo-nextest not installed; run 'just install-nextest'. Falling back to cargo test." >&2
    cargo test -p shakedown-rs --all-features "${vertical_tests[@]}" -- --include-ignored
  fi

# ----------------------------
# `shakedown` library — fast local loop
# ----------------------------

test-lib:
  cargo test -p shakedown-rs

test-macros:
  cargo test -p shakedown-macros

test-outbox-sqlite:
  cargo test -p shakedown-rs --features outbox,sqlite --test outbox_sqlite

# ----------------------------
# `shakedown` — load / performance (`load` feature)
# ----------------------------

# Open-model load driver, HdrHistogram metrics, warmup, JSON reports, baselines, performance assertions,
# and `run_scenario` + failure-timeline wiring. Runs `#[cfg(feature = "load")]` unit tests plus
# `load_handle` and `load_performance` integration binaries (no Docker).
check-load:
  cargo check -p shakedown-rs --features load --all-targets

clippy-load:
  cargo clippy -p shakedown-rs --features load --all-targets -- -D warnings

# Full load feature test run; uses nextest when `cargo-nextest` is on PATH (same idea as `just test`).
test-load:
  if command -v cargo-nextest >/dev/null 2>&1; then \
    cargo nextest run -p shakedown-rs --features load; \
  else \
    echo "cargo-nextest not installed; falling back to cargo test." >&2; \
    cargo test -p shakedown-rs --features load; \
  fi

# Quick smoke: open-model scheduling + event log merge (`tests/load_handle.rs` only).
test-load-handle:
  cargo test -p shakedown-rs --features load --test load_handle

# Performance stack integration: SLO assertions, JSON reports, baselines, regression checks, and failure-timeline JSON.
test-load-performance:
  cargo test -p shakedown-rs --features load --test load_performance

# Every integration feature, every test target, including `#[ignore]` (needs Docker for ignored tests). Does not enable `no-diagnostics`, so bollard diagnostics tests run. Uses nextest when installed (same idea as `just test`).
test-all-include-ignored:
  if command -v cargo-nextest >/dev/null 2>&1; then \
    cargo nextest run -p shakedown-rs --features "kafka,postgres,mariadb,mysql,outbox,rabbitmq,sqlite,fault-injection" --run-ignored all; \
  else \
    echo "cargo-nextest not installed; falling back to cargo test." >&2; \
    cargo test -p shakedown-rs --features "kafka,postgres,mariadb,mysql,outbox,rabbitmq,sqlite,fault-injection" -- --include-ignored; \
  fi

# ----------------------------
# Docker-backed `#[ignore]` tests (one recipe per integration binary)
# ----------------------------

test-kafka-ignored:
  cargo test -p shakedown-rs --features kafka --test macro_kafka -- --ignored

test-postgres-ignored:
  cargo test -p shakedown-rs --features postgres --test postgres_vertical -- --ignored

test-mariadb-ignored:
  cargo test -p shakedown-rs --features mariadb --test mariadb_vertical -- --ignored

test-mysql-ignored:
  cargo test -p shakedown-rs --features mysql --test mysql_vertical -- --ignored

test-outbox-postgres-ignored:
  cargo test -p shakedown-rs --features outbox,postgres,kafka --test outbox_postgres -- --ignored

test-outbox-rabbit-ignored:
  cargo test -p shakedown-rs --features outbox,postgres,rabbitmq --test outbox_rabbit -- --ignored

# Bollard log stream / Docker events / stats rings (requires Docker; do not combine with `--all-features` on `shakedown`, which sets `no-diagnostics`).
test-diagnostics-integration-ignored:
  cargo test -p shakedown-rs --features kafka --test diagnostics_integration -- --ignored

test-toxiproxy-ignored:
  cargo test -p shakedown-rs --features fault-injection --test toxiproxy_vertical -- --ignored

test-fault-injection-kafka-ignored:
  cargo test -p shakedown-rs --features kafka,fault-injection --test fault_injection_kafka -- --ignored

# MongoDB replica set under open-model load while forcing a primary step-down (Docker; `#[ignore]` by default).
test-mongo-cluster-load-disruption-ignored:
  cargo test -p shakedown-rs --features mongodb-cluster,load --test mongo_cluster_load_disruption -- --ignored

# Book chapter tests, sample services (`order-service`, `fulfillment-service`), and Docker images for them live in the sibling `shakedown-example` repository (see its `justfile` and README).
