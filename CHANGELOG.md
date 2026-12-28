# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html)
(with Cargo’s `0.x` flexibility until 1.0 — see the workspace README).

## 0.1.0 — not published

`shakedown-rs` 0.1.0 and `shakedown-macros` 0.1.0 have not been published to crates.io. This commit does not publish them. There is no GitHub release for `v0.1.0`.

### Added

- Crate surface prepared for **`shakedown-rs`** and **`shakedown-macros`**. Still unpublished.
- Package name: the library is packaged as **`shakedown-rs`** because the `shakedown` name on crates.io belongs to an unrelated project. Its library target keeps the crate name `shakedown`, so adopters add `shakedown-rs = { version = "0.1", … }` and keep writing `use shakedown::…` and `#[shakedown::test]`. docs.rs lives at `https://docs.rs/shakedown-rs` (the API reference stays empty until 0.1.0 is published).
- Scenario lifecycle: provision → readiness → seed → run → assert → teardown via `run_scenario` and `#[shakedown::test]` / `#[shakedown::faulty_test]`. The assert phase logs that it started. It does not run user assertions; those stay in the scenario body.
- Opt-in Cargo features for real infrastructure (Kafka, Postgres, Redis, RabbitMQ, SQLite, and more), mock services (default), services under test, outbox/publication verification, fault injection, load, and cluster layouts (`kafka-cluster`, `postgres-cluster`, `rabbitmq-cluster`, `redis-sentinel`, `mongodb-cluster`).
- Structured errors separating scenario failures from infrastructure failures, plus failure timelines for CI evidence.
- Separate proc-macro crate with trybuild compile-fail coverage for attribute ergonomics.
- Load runs: closed-model `LoadPhase::constant_vus` virtual users repeat their work on the shared runtime until the phase ends; they ignore `workers`, `max_workers`, and the saturation policy. `LoadRuntime::Dedicated` is rejected with `LoadError::UnsupportedRuntime` before a handle or timeline row exists. A panicking virtual user fails the run with `LoadError::DriverFailed`. A virtual user still mid-iteration after the phase ends, shutdown arrives, or the run fails is aborted once `LoadProfileBuilder::virtual_user_stop_grace` (default 5 s) has passed, instead of holding the phase open.
- Load runs: opt-in recovery budget via `LoadProfileBuilder::recovery(RecoveryConfig)`. The driver stops with `LoadError::RecoveryTimeout` when the rolling error rate stays above the budget's threshold for its whole timeout, in open-model scheduling (including a `SaturationPolicy::Queue` wait) and closed-model runs. Paused time is not charged. Without the call a run is never stopped because of its error rate.
- Load metrics: `LoadMetrics::p999` and `LoadMetrics::quantile(q)` (fraction in `0.0..=1.0`, clamped) next to p50/p90/p95/p99; JSON run reports gain `p999_ns` (read as `0` from older reports).
- Load metrics: latency percentiles, min/max and the report histogram cover **successful** iterations only, so fast failures no longer pull them down. Failed iterations have `LoadMetrics::failure_latency_quantile`.
- Load metrics: open-model latency is measured from each arrival's **scheduled** time, so time spent waiting for a free worker (`SaturationPolicy::Queue`) or behind a late scheduler counts (no coordinated omission for recorded iterations; arrivals dropped under the default `SaturationPolicy::Drop`, and failed or aborted iterations, are absent from these percentiles). The work alone is available as `LoadMetrics::service_time_quantile`. Closed-model latency is unchanged (service time).
- Load metrics: `LoadMetrics::throughput` divides by the run's window (start, or warmup end, until the driver finished the profile and drained or aborted the open-model iterations already dispatched) instead of the time until the call, so reading it after the run no longer dilutes it.
- Load baselines: reports and baselines use schema version 2, which records the success-only latency and the run-window throughput definitions above. Comparing against a baseline saved under schema version 1 fails on `schema_version`; save a new baseline with `LoadMetrics::save_baseline`.
- Load runs: after an open-model profile finishes normally, the driver waits up to `LoadProfileBuilder::virtual_user_stop_grace` (default 5 s) for dispatched iterations to finish, then aborts the rest. Iterations aborted there, or when the run ends by shutdown or a driver error, are recorded as failures.
- Load profiles: `LoadProfileBuilder::virtual_user_stop_grace(Duration)` sets how long closed-model virtual users may finish an in-flight iteration before they are aborted (default `LoadProfileBuilder::DEFAULT_VIRTUAL_USER_STOP_GRACE`, 5 s).
- Neo4j: the default image is **Community** (`neo4j:5-community`). It needs no license acceptance and gives every scenario the shared `neo4j` database, isolated by a harness-owned `shakedown_namespace`. `execute_cypher` and `query_cypher` bind `$shakedown_namespace` for the caller's query, `assert_node_exists` and `assert_relationship_exists` add the namespace filter themselves, and teardown deletes nodes and relationships that carry the namespace. Queries must stamp or filter on the property themselves; services under test receive the namespace as `NEO4J_NAMESPACE`. Enterprise with per-scenario databases is an explicit opt-in through `Neo4jResource::with_enterprise_license_accepted`, `SHAKEDOWN_NEO4J_ACCEPT_LICENSE_AGREEMENT=yes`, or `resources = [Neo4j(enterprise = true)]`; only then is `NEO4J_ACCEPT_LICENSE_AGREEMENT=yes` passed to the container. An Enterprise tag without the opt-in fails at provision with a hint.
- Load runs: `LoadHandle::await_phase` returns `LoadError::DriverStopped` when the driver ends before reaching the phase (for example after a `RecoveryTimeout`) instead of never returning. Dropping a `LoadHandle` aborts a driver that has not stopped within 5 seconds, and no longer panics outside a Tokio runtime.
