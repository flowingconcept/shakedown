# Publishing Shakedown 0.1.0

Manual release runbook for `shakedown-macros` 0.1.0 and `shakedown-rs` 0.1.0 (library crate name `shakedown`). There is no tag-triggered publish workflow; a maintainer runs these steps by hand from a clean checkout of the release commit.

Do not publish from a dirty or unpushed tree. Publishing a version on crates.io cannot be undone, only yanked.

## 1. Preconditions

- The release PR from `release/0.1.0-prep` into `master` is merged, and the unpublished wording in `README.md` and `CHANGELOG.md` was flipped in the last commit of that PR. `v0.1.0` will point at that commit.
- The working tree is clean (`git status --short` prints nothing) and HEAD is the commit that will be tagged.
- `Cargo.lock` has no yanked pins, and both crate directories contain `LICENSE`.
- You are logged in to crates.io (`cargo login`) with rights to publish `shakedown-macros` and `shakedown-rs`.

## 2. Verification bar

Run from the repository root:

```bash
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
cargo +1.88 check --locked --workspace --all-features
RUSTDOCFLAGS="-D warnings --cfg docsrs" cargo +nightly doc -p shakedown-rs --no-deps --features "grpc,tcp-mock-services,udp-mock-services,diagnostics,kafka,kafka-cluster,postgres,postgres-cluster,mariadb,mysql,sqlite,sqlx,duckdb,outbox,rabbitmq,rabbitmq-cluster,fault-injection,redis,valkey,redis-sentinel,mongodb,mongodb-cluster,nats,neo4j,elasticsearch,opensearch,qdrant,weaviate,influxdb,timescaledb,cluster,services,load"
RUSTDOCFLAGS="-D warnings --cfg docsrs" cargo +nightly doc -p shakedown-macros --no-deps --all-features
cargo test --locked --workspace
cargo package --locked --workspace --exclude shakedown-examples
cargo package --locked --list -p shakedown-macros
cargo package --locked --list -p shakedown-rs
```

All commands must pass. `cargo package` must not warn about yanked packages, and both `--list` outputs must include `LICENSE`.

GitHub Actions on the same commit must be green: `msrv`, `package`, clippy `--all-features`, strict docs, and the Docker CI jobs. One `resource-smoke.yml` run on that commit must be green too.

## 3. Dry run

Publish `shakedown-macros` first, because `shakedown-rs` depends on it.

```bash
cargo publish --locked --dry-run -p shakedown-macros
```

A `shakedown-rs` dry run resolves `shakedown-macros` from the crates.io index, so before the macros crate is published it fails to find version 0.1.0. Check the library package contents with `cargo package` instead, and dry-run `shakedown-rs` in step 5 once the macros crate is on the index.

## 4. Publish `shakedown-macros`

```bash
cargo publish --locked -p shakedown-macros
```

Wait until `shakedown-macros` 0.1.0 is visible on the crates.io index:

```bash
cargo info shakedown-macros@0.1.0
```

Index propagation usually takes a few minutes. Do not continue until it resolves.

## 5. Publish `shakedown-rs`

```bash
cargo publish --locked --dry-run -p shakedown-rs
cargo publish --locked -p shakedown-rs
```

## 6. Tag `v0.1.0`

Tag the published commit, which is the commit with the unpublished wording flipped:

```bash
git tag -a v0.1.0 -m "Shakedown 0.1.0"
git push origin v0.1.0
```

## 7. GitHub Release

Create the GitHub Release from the `v0.1.0` tag, using the `0.1.0` notes in `CHANGELOG.md` as the release body.

## 8. Post-publish checklist

- https://crates.io/crates/shakedown-macros and https://crates.io/crates/shakedown-rs show 0.1.0.
- https://docs.rs/shakedown-macros and https://docs.rs/shakedown-rs build successfully for 0.1.0.
- In a fresh crate, `shakedown-rs` = { version = "0.1", features = ["sqlite"] } resolves, and the README quick start compiles and runs.
- `SECURITY.md` still describes the latest published `0.X` line.
- The Neo4j Community shared-database caveat is still in the operator docs.

