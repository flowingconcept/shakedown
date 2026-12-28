//! Integration tests for [`shakedown::LoadHandle`] on both traffic models: scheduling, metrics, phase
//! events, recovery budgets, and how a run ends.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use shakedown::{
    run_scenario, Context, EventLog, LoadError, LoadPhase, LoadProfile, LoadRuntime, Rate,
    RecoveryConfig, SaturationPolicy,
};

#[tokio::test]
async fn open_model_ten_per_second_for_five_seconds_within_tolerance() {
    let mut context = Context::new();
    let mut event_log = EventLog::new();

    run_scenario(
        &mut context,
        "load-open-model-10rps-5s",
        |scenario_context| {
            Box::pin(async move {
                let profile = LoadProfile::open_model()
                    .phase(LoadPhase::constant(
                        Duration::from_secs(5),
                        Rate::per_second(10.0),
                    ))
                    .workers(20)
                    .max_workers(20)
                    .build()
                    .expect("valid profile");

                let handle = scenario_context
                    .start_load("baseline", profile, || async { Ok::<(), &str>(()) })
                    .await
                    .expect("start_load");

                let metrics = handle.stop().await.expect("stop");
                let total = metrics.total_iterations();
                assert!(
                    (40..=60).contains(&total),
                    "expected ~50 total iterations (±20%), got {total}"
                );
                assert_eq!(metrics.dropped_iterations(), 0);
                assert_eq!(metrics.successful_operations(), total);
            })
        },
        &mut event_log,
    )
    .await
    .expect("run_scenario");
}

#[tokio::test]
async fn load_phase_events_merge_into_event_log_via_run_scenario() {
    let mut context = Context::new();
    let mut event_log = EventLog::new();

    run_scenario(
        &mut context,
        "load-phase-events",
        |scenario_context| {
            Box::pin(async move {
                let profile = LoadProfile::open_model()
                    .phase(
                        LoadPhase::constant(Duration::from_millis(150), Rate::per_second(80.0))
                            .named("burst"),
                    )
                    .workers(16)
                    .max_workers(16)
                    .build()
                    .expect("profile");

                let handle = scenario_context
                    .start_load("orders", profile, || async { Ok::<(), &str>(()) })
                    .await
                    .expect("start_load");

                handle.await_phase("burst").await.expect("await_phase");

                handle.stop().await.expect("stop");
            })
        },
        &mut event_log,
    )
    .await
    .expect("run_scenario");

    assert!(
        event_log.events().any(|entry| entry.source == "load"),
        "expected at least one load-sourced event in the merged log"
    );
}

#[tokio::test]
async fn await_recovery_resolves_after_error_burst_stops() {
    let mut context = Context::new();
    let mut event_log = EventLog::new();

    run_scenario(
        &mut context,
        "load-await-recovery",
        |scenario_context| {
            Box::pin(async move {
                let profile = LoadProfile::open_model()
                    .phase(LoadPhase::constant(
                        Duration::from_secs(3),
                        Rate::per_second(200.0),
                    ))
                    .workers(4)
                    .max_workers(4)
                    .build()
                    .expect("profile");

                let fail_until = Arc::new(AtomicU64::new(8));
                let handle = scenario_context
                    .start_load("burst", profile, move || {
                        let fail_until = fail_until.clone();
                        async move {
                            let n = fail_until.fetch_sub(1, Ordering::SeqCst);
                            if n > 0 {
                                Err("injected failure")
                            } else {
                                Ok::<(), &str>(())
                            }
                        }
                    })
                    .await
                    .expect("start_load");

                let recovered = handle
                    .await_recovery_with_config(
                        RecoveryConfig::new(Duration::from_secs(5))
                            .with_rolling_window(Duration::from_millis(400))
                            .with_poll_interval(Duration::from_millis(20)),
                    )
                    .await
                    .expect("await_recovery");
                assert!(
                    !recovered.is_zero(),
                    "expected non-zero disruption span, got {recovered:?}"
                );

                handle.stop().await.expect("stop");
            })
        },
        &mut event_log,
    )
    .await
    .expect("run_scenario");

    assert!(event_log.events().any(|entry| {
        entry.source == "load"
            && entry.message.contains("error rate returned to")
            && entry.message.contains("disruption")
    }));
}

#[tokio::test]
async fn driver_stops_when_profile_recovery_timeout_elapses() {
    let mut context = Context::new();
    let mut event_log = EventLog::new();
    let timeout = Duration::from_millis(200);

    run_scenario(
        &mut context,
        "load-recovery-timeout",
        move |scenario_context| {
            Box::pin(async move {
                // Given an open-model profile with a 200ms recovery budget and work that always fails
                let profile = LoadProfile::open_model()
                    .phase(LoadPhase::constant(
                        Duration::from_secs(4),
                        Rate::per_second(80.0),
                    ))
                    .workers(16)
                    .max_workers(16)
                    .recovery(
                        RecoveryConfig::new(timeout)
                            .with_error_rate_threshold(0.0)
                            .with_rolling_window(Duration::from_secs(1))
                            .with_poll_interval(Duration::from_millis(20)),
                    )
                    .build()
                    .expect("profile");

                // When the load runs
                let started = std::time::Instant::now();
                let handle = scenario_context
                    .start_load("failing", profile, || async { Err::<(), &str>("down") })
                    .await
                    .expect("start_load");
                let error = handle.stop().await.expect_err("recovery budget");
                let elapsed = started.elapsed();

                // Then the driver stops with the profile timeout long before the 4s phase ends
                assert!(
                    matches!(error, LoadError::RecoveryTimeout { timeout: got } if got == timeout),
                    "expected the profile recovery timeout, got {error}"
                );
                assert!(
                    elapsed < Duration::from_millis(2500),
                    "driver ignored the recovery timeout and kept running ({elapsed:?})"
                );
            })
        },
        &mut event_log,
    )
    .await
    .expect("run_scenario");
}

#[tokio::test]
async fn open_model_phase_shorter_than_recovery_timeout_completes() {
    let mut context = Context::new();
    let mut event_log = EventLog::new();

    run_scenario(
        &mut context,
        "load-recovery-timeout-not-yet",
        |scenario_context| {
            Box::pin(async move {
                // Given a 5s recovery budget and a phase that ends after 250ms of constant failures
                let profile = LoadProfile::open_model()
                    .phase(LoadPhase::constant(
                        Duration::from_millis(250),
                        Rate::per_second(40.0),
                    ))
                    .workers(8)
                    .max_workers(8)
                    .recovery(RecoveryConfig::new(Duration::from_secs(5)))
                    .build()
                    .expect("profile");

                // When the load runs
                let handle = scenario_context
                    .start_load("short-errors", profile, || async {
                        Err::<(), &str>("blip")
                    })
                    .await
                    .expect("start_load");
                let metrics = handle.stop().await.expect("phase ends before timeout");

                // Then the run completes and the failures were still recorded
                assert!(
                    metrics.failed_operations() > 0,
                    "open-model iterations should still be recorded"
                );
            })
        },
        &mut event_log,
    )
    .await
    .expect("run_scenario");
}

#[tokio::test]
async fn run_without_a_recovery_budget_is_never_stopped_by_its_error_rate() {
    let mut context = Context::new();
    let mut event_log = EventLog::new();

    run_scenario(
        &mut context,
        "load-no-recovery-budget",
        |scenario_context| {
            Box::pin(async move {
                // Given a profile that never opted in to a recovery budget and work that always fails
                let profile = LoadProfile::open_model()
                    .phase(LoadPhase::constant(
                        Duration::from_millis(600),
                        Rate::per_second(50.0),
                    ))
                    .workers(8)
                    .max_workers(8)
                    .build()
                    .expect("profile");

                // When the load runs through its whole phase
                let handle = scenario_context
                    .start_load("always-failing", profile, || async {
                        Err::<(), &str>("down")
                    })
                    .await
                    .expect("start_load");
                let result = handle.stop().await;

                // Then the run completes instead of failing on error rate
                let metrics = result.expect("no budget means no recovery timeout");
                assert_eq!(metrics.successful_operations(), 0);
                assert!(metrics.failed_operations() > 0);
            })
        },
        &mut event_log,
    )
    .await
    .expect("run_scenario");
}

#[tokio::test]
async fn open_model_queue_blocked_on_stuck_workers_still_honors_recovery_timeout() {
    let mut context = Context::new();
    let mut event_log = EventLog::new();
    let timeout = Duration::from_millis(200);

    run_scenario(
        &mut context,
        "load-recovery-timeout-queue-blocked",
        move |scenario_context| {
            Box::pin(async move {
                // Given a single queued worker and work that fails three times, then hangs
                let calls = Arc::new(AtomicU64::new(0));
                let profile = LoadProfile::open_model()
                    .phase(LoadPhase::constant(
                        Duration::from_secs(5),
                        Rate::per_second(50.0),
                    ))
                    .workers(1)
                    .max_workers(1)
                    .on_saturation(SaturationPolicy::Queue)
                    .recovery(
                        RecoveryConfig::new(timeout).with_poll_interval(Duration::from_millis(20)),
                    )
                    .build()
                    .expect("profile");

                // When the scheduler blocks waiting for the hung worker
                let started = std::time::Instant::now();
                let handle = scenario_context
                    .start_load("queue-stuck", profile, move || {
                        let calls = calls.clone();
                        async move {
                            if calls.fetch_add(1, Ordering::SeqCst) < 3 {
                                Err("down")
                            } else {
                                tokio::time::sleep(Duration::from_secs(30)).await;
                                Ok(())
                            }
                        }
                    })
                    .await
                    .expect("start_load");
                let error = handle.stop().await.expect_err("recovery budget");

                // Then the budget still stops the run while the scheduler is waiting
                assert!(
                    matches!(error, LoadError::RecoveryTimeout { .. }),
                    "{error}"
                );
                assert!(
                    started.elapsed() < Duration::from_secs(3),
                    "scheduler stayed blocked on the queue ({:?})",
                    started.elapsed()
                );
            })
        },
        &mut event_log,
    )
    .await
    .expect("run_scenario");
}

#[tokio::test]
async fn pausing_does_not_consume_the_recovery_budget() {
    let mut context = Context::new();
    let mut event_log = EventLog::new();

    run_scenario(
        &mut context,
        "load-recovery-timeout-paused",
        |scenario_context| {
            Box::pin(async move {
                // Given a 400ms budget, work that always fails, and a 1s rolling window
                let profile = LoadProfile::open_model()
                    .phase(LoadPhase::constant(
                        Duration::from_secs(5),
                        Rate::per_second(100.0),
                    ))
                    .workers(8)
                    .max_workers(8)
                    .recovery(
                        RecoveryConfig::new(Duration::from_millis(400))
                            .with_poll_interval(Duration::from_millis(20)),
                    )
                    .build()
                    .expect("profile");
                let started = std::time::Instant::now();
                let handle = scenario_context
                    .start_load("paused", profile, || async { Err::<(), &str>("down") })
                    .await
                    .expect("start_load");

                // When the run is paused for 600ms, which is longer than the whole budget
                tokio::time::sleep(Duration::from_millis(150)).await;
                handle.pause();
                tokio::time::sleep(Duration::from_millis(600)).await;
                handle.resume();
                let error = handle.stop().await.expect_err("recovery budget");

                // Then the pause was not charged: the budget ran out only after the remaining ~250ms
                assert!(
                    matches!(error, LoadError::RecoveryTimeout { .. }),
                    "{error}"
                );
                assert!(
                    started.elapsed() >= Duration::from_millis(900),
                    "pause was charged to the budget ({:?})",
                    started.elapsed()
                );
            })
        },
        &mut event_log,
    )
    .await
    .expect("run_scenario");
}

#[tokio::test]
async fn closed_model_stops_when_profile_recovery_timeout_elapses() {
    let mut context = Context::new();
    let mut event_log = EventLog::new();
    let timeout = Duration::from_millis(200);

    run_scenario(
        &mut context,
        "load-closed-model-recovery-timeout",
        move |scenario_context| {
            Box::pin(async move {
                // Given four virtual users for 4s with a 200ms budget and work that always fails
                let profile = LoadProfile::open_model()
                    .phase(LoadPhase::constant_vus(Duration::from_secs(4), 4))
                    .recovery(
                        RecoveryConfig::new(timeout).with_poll_interval(Duration::from_millis(20)),
                    )
                    .build()
                    .expect("profile");

                // When the load runs
                let started = std::time::Instant::now();
                let handle = scenario_context
                    .start_load("vus-failing", profile, || async {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                        Err::<(), &str>("down")
                    })
                    .await
                    .expect("start_load");
                let error = handle.stop().await.expect_err("recovery budget");

                // Then the users are stopped with the profile timeout long before 4s
                assert!(
                    matches!(error, LoadError::RecoveryTimeout { timeout: got } if got == timeout),
                    "expected the profile recovery timeout, got {error}"
                );
                assert!(
                    started.elapsed() < Duration::from_millis(2500),
                    "virtual users ignored the recovery timeout ({:?})",
                    started.elapsed()
                );
            })
        },
        &mut event_log,
    )
    .await
    .expect("run_scenario");
}

fn explode() -> Result<(), &'static str> {
    panic!("virtual user exploded")
}

#[tokio::test]
async fn closed_model_panicking_virtual_user_fails_the_run() {
    let mut context = Context::new();
    let mut event_log = EventLog::new();

    run_scenario(
        &mut context,
        "load-closed-model-panic",
        |scenario_context| {
            Box::pin(async move {
                // Given virtual users whose work panics
                let profile = LoadProfile::open_model()
                    .phase(LoadPhase::constant_vus(Duration::from_secs(2), 2))
                    .build()
                    .expect("profile");

                // When the load runs
                let handle = scenario_context
                    .start_load("vus-panicking", profile, || async { explode() })
                    .await
                    .expect("start_load");
                let result = handle.stop().await;

                // Then the panic is reported instead of being swallowed as a clean run
                assert!(
                    matches!(result, Err(LoadError::DriverFailed { .. })),
                    "expected DriverFailed, got {result:?}"
                );
            })
        },
        &mut event_log,
    )
    .await
    .expect("run_scenario");
}

#[tokio::test]
async fn closed_model_shared_runtime_repeats_vu_iterations() {
    let mut context = Context::new();
    let mut event_log = EventLog::new();
    let vu_count = 4usize;

    run_scenario(
        &mut context,
        "load-closed-model-vus",
        move |scenario_context| {
            Box::pin(async move {
                // Given four virtual users for 500ms whose work takes 15ms
                let iterations = Arc::new(AtomicU64::new(0));
                let profile = LoadProfile::open_model()
                    .phase(LoadPhase::constant_vus(
                        Duration::from_millis(500),
                        vu_count,
                    ))
                    .workers(1)
                    .max_workers(1)
                    .build()
                    .expect("profile");
                let iterations_for_work = iterations.clone();

                // When the load runs to completion
                let handle = scenario_context
                    .start_load("vus", profile, move || {
                        let iterations_for_work = iterations_for_work.clone();
                        async move {
                            iterations_for_work.fetch_add(1, Ordering::SeqCst);
                            tokio::time::sleep(Duration::from_millis(15)).await;
                            Ok::<(), &str>(())
                        }
                    })
                    .await
                    .expect("start_load");
                let metrics = handle.stop().await.expect("closed model finished");

                // Then every iteration was recorded and each user sent more than once
                let recorded = metrics.successful_operations();
                let observed = iterations.load(Ordering::SeqCst);
                assert_eq!(recorded, observed);
                assert!(
                    recorded >= u64::try_from(vu_count).expect("vu count") * 2,
                    "each virtual user should send, wait, and send again (recorded {recorded})"
                );
                // Closed-model latency is service time; waiting for a worker is not added
                let latency = metrics.p50();
                let service = metrics.service_time_quantile(0.5);
                let delta = latency.abs_diff(service);
                assert!(
                    delta <= Duration::from_millis(5),
                    "closed-model p50 {latency:?} should match service time {service:?}"
                );
            })
        },
        &mut event_log,
    )
    .await
    .expect("run_scenario");

    assert!(
        event_log.events().any(|entry| entry.source == "load"),
        "a closed-model run that executed should record load timeline rows"
    );
}

#[tokio::test]
async fn dedicated_runtime_closed_model_fails_before_timeline() {
    let mut context = Context::new();
    let mut event_log = EventLog::new();

    run_scenario(
        &mut context,
        "load-closed-model-unsupported-runtime",
        |scenario_context| {
            Box::pin(async move {
                // Given a closed-model profile that asks for a dedicated runtime
                let iterations = Arc::new(AtomicU64::new(0));
                let profile = LoadProfile::open_model()
                    .phase(LoadPhase::constant_vus(Duration::from_secs(2), 2))
                    .runtime(LoadRuntime::Dedicated { threads: 2 })
                    .build()
                    .expect("profile");
                let iterations_for_work = iterations.clone();

                // When the load is started
                let result = scenario_context
                    .start_load("vus", profile, move || {
                        let iterations_for_work = iterations_for_work.clone();
                        async move {
                            iterations_for_work.fetch_add(1, Ordering::SeqCst);
                            Ok::<(), &str>(())
                        }
                    })
                    .await;
                tokio::time::sleep(Duration::from_millis(40)).await;

                // Then it is refused and no virtual user ever ran
                assert!(
                    matches!(result, Err(LoadError::UnsupportedRuntime)),
                    "expected UnsupportedRuntime"
                );
                assert_eq!(
                    iterations.load(Ordering::SeqCst),
                    0,
                    "skipped closed-model run must not execute virtual users"
                );
            })
        },
        &mut event_log,
    )
    .await
    .expect("run_scenario");

    assert!(
        event_log.events().all(|entry| entry.source != "load"),
        "unsupported runtime must not record load timeline rows"
    );
}

#[tokio::test]
async fn closed_model_pausing_does_not_consume_the_recovery_budget() {
    let mut context = Context::new();

    // Given four virtual users that always fail against a 400ms budget
    let profile = LoadProfile::open_model()
        .phase(LoadPhase::constant_vus(Duration::from_secs(5), 4))
        .recovery(
            RecoveryConfig::new(Duration::from_millis(400))
                .with_poll_interval(Duration::from_millis(20)),
        )
        .build()
        .expect("profile");
    let started = std::time::Instant::now();
    let handle = context
        .start_load("vus-paused", profile, || async {
            tokio::time::sleep(Duration::from_millis(5)).await;
            Err::<(), &str>("down")
        })
        .await
        .expect("start_load");

    // When the run is paused for 600ms, which is longer than the whole budget
    tokio::time::sleep(Duration::from_millis(150)).await;
    handle.pause();
    tokio::time::sleep(Duration::from_millis(600)).await;
    handle.resume();
    let error = handle.stop().await.expect_err("recovery budget");

    // Then the pause was not charged: the budget ran out only after the time left when it began
    assert!(
        matches!(error, LoadError::RecoveryTimeout { .. }),
        "{error}"
    );
    assert!(
        started.elapsed() >= Duration::from_millis(800),
        "pause was charged to the budget ({:?})",
        started.elapsed()
    );
}

#[tokio::test(start_paused = true)]
async fn closed_model_work_that_never_finishes_is_aborted_after_the_phase_ends() {
    let mut context = Context::new();

    // Given one virtual user whose work outlives the 100ms phase by a very long time
    let profile = LoadProfile::open_model()
        .phase(LoadPhase::constant_vus(Duration::from_millis(100), 1))
        .build()
        .expect("profile");
    let started = tokio::time::Instant::now();
    let handle = context
        .start_load("vus-stuck", profile, || async {
            tokio::time::sleep(Duration::from_secs(3600)).await;
            Ok::<(), &str>(())
        })
        .await
        .expect("start_load");

    // When the run is stopped
    let metrics = handle.stop().await.expect("stop");

    // Then the phase did not stay open for the hour: the user was aborted after its grace period
    assert!(
        started.elapsed() < Duration::from_secs(60),
        "stuck virtual user held the phase open ({:?})",
        started.elapsed()
    );
    assert_eq!(metrics.total_iterations(), 0);
}

#[tokio::test(start_paused = true)]
async fn dropping_a_handle_aborts_a_driver_that_does_not_stop() {
    struct DropFlag(Arc<std::sync::atomic::AtomicBool>);
    impl Drop for DropFlag {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    let mut context = Context::new();

    // Given a driver sitting in an hour-long pause phase, which ignores shutdown
    let driver_ended = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let flag = Arc::new(DropFlag(driver_ended.clone()));
    let profile = LoadProfile::open_model()
        .phase(LoadPhase::pause(Duration::from_secs(3600)))
        .build()
        .expect("profile");
    let handle = context
        .start_load("pausing", profile, move || {
            let _flag = flag.clone();
            async { Ok::<(), &str>(()) }
        })
        .await
        .expect("start_load");
    tokio::time::sleep(Duration::from_millis(10)).await;

    // When the handle is dropped
    drop(handle);

    // Then the driver gets a grace period and is aborted once it has passed
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(
        !driver_ended.load(Ordering::SeqCst),
        "driver was aborted before its grace period"
    );
    tokio::time::sleep(Duration::from_secs(10)).await;
    assert!(
        driver_ended.load(Ordering::SeqCst),
        "driver was never aborted after the handle was dropped"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn await_phase_returns_driver_stopped_when_the_run_fails_before_that_phase() {
    let mut context = Context::new();

    // Given a two-phase profile whose first phase exhausts its 200ms recovery budget
    let profile = LoadProfile::open_model()
        .phase(LoadPhase::constant(
            Duration::from_secs(4),
            Rate::per_second(80.0),
        ))
        .phase(LoadPhase::constant(
            Duration::from_secs(1),
            Rate::per_second(10.0),
        ))
        .recovery(
            RecoveryConfig::new(Duration::from_millis(200))
                .with_poll_interval(Duration::from_millis(20)),
        )
        .build()
        .expect("profile");
    let handle = context
        .start_load("failing", profile, || async { Err::<(), &str>("down") })
        .await
        .expect("start_load");

    // When a caller awaits the second phase, which the driver never reaches
    let awaited = tokio::time::timeout(Duration::from_secs(3), handle.await_phase("1")).await;

    // Then the wait ends with DriverStopped instead of hanging
    assert!(
        matches!(awaited, Ok(Err(LoadError::DriverStopped))),
        "expected DriverStopped, got {awaited:?}"
    );
}

/// Open model with one worker and [`SaturationPolicy::Queue`]: arrivals pile up behind a slow
/// worker, and their latency (from the scheduled arrival) must include that wait, while service
/// time stays at the work's own duration.
#[tokio::test]
async fn open_model_latency_includes_wait_for_a_worker() {
    let mut context = Context::new();
    let mut event_log = EventLog::new();

    run_scenario(
        &mut context,
        "load-open-model-coordinated-omission",
        |scenario_context| {
            Box::pin(async move {
                let profile = LoadProfile::open_model()
                    .phase(LoadPhase::constant(
                        Duration::from_millis(300),
                        Rate::per_second(50.0),
                    ))
                    .workers(1)
                    .max_workers(1)
                    .on_saturation(SaturationPolicy::Queue)
                    .build()
                    .expect("profile");

                let handle = scenario_context
                    .start_load("slow-worker", profile, || async {
                        tokio::time::sleep(Duration::from_millis(40)).await;
                        Ok::<(), &str>(())
                    })
                    .await
                    .expect("start_load");

                let metrics = handle.stop().await.expect("stop");
                assert!(metrics.successful_operations() >= 10);
                let service = metrics.service_time_quantile(1.0);
                let latency = metrics.quantile(1.0);
                assert!(
                    service >= Duration::from_millis(40) && service < Duration::from_millis(200),
                    "service time is the work alone, got {service:?}"
                );
                assert!(
                    latency >= service + Duration::from_millis(100),
                    "latency must include the queueing behind the single worker: \
                     latency {latency:?}, service {service:?}"
                );
            })
        },
        &mut event_log,
    )
    .await
    .expect("run_scenario");
}

/// A closed-model user stuck in its iteration is aborted after the configured grace, not 5 s.
#[tokio::test]
async fn closed_model_virtual_user_stop_grace_is_configurable() {
    let mut context = Context::new();
    let mut event_log = EventLog::new();

    run_scenario(
        &mut context,
        "load-closed-model-stop-grace",
        |scenario_context| {
            Box::pin(async move {
                let profile = LoadProfile::open_model()
                    .phase(LoadPhase::constant_vus(Duration::from_millis(100), 2))
                    .virtual_user_stop_grace(Duration::from_millis(100))
                    .build()
                    .expect("profile");

                let started = std::time::Instant::now();
                let handle = scenario_context
                    .start_load("stuck", profile, || async {
                        tokio::time::sleep(Duration::from_secs(60)).await;
                        Ok::<(), &str>(())
                    })
                    .await
                    .expect("start_load");

                let metrics = handle.stop().await.expect("stop");
                let elapsed = started.elapsed();
                assert!(
                    elapsed < Duration::from_secs(2),
                    "stuck users should be aborted `100 ms after the phase, took {elapsed:?}"
                );
                assert_eq!(metrics.successful_operations(), 0);
            })
        },
        &mut event_log,
    )
    .await
    .expect("run_scenario");
}

#[tokio::test]
async fn throughput_stays_put_after_stop() {
    let mut context = Context::new();
    let mut event_log = EventLog::new();

    run_scenario(
        &mut context,
        "load-throughput-after-stop",
        |scenario_context| {
            Box::pin(async move {
                // Given a short open-model run that completes
                let profile = LoadProfile::open_model()
                    .phase(LoadPhase::constant(
                        Duration::from_millis(200),
                        Rate::per_second(20.0),
                    ))
                    .workers(4)
                    .max_workers(4)
                    .build()
                    .expect("profile");
                let handle = scenario_context
                    .start_load("throughput", profile, || async { Ok::<(), &str>(()) })
                    .await
                    .expect("start_load");
                // When we stop the run, record throughput, wait, and read it again
                let metrics = handle.stop().await.expect("stop");
                let at_stop = metrics.throughput();
                tokio::time::sleep(Duration::from_millis(250)).await;
                let later = metrics.throughput();
                // Then the later reading matches the finished-run window
                assert!(
                    (at_stop - later).abs() < f64::EPSILON,
                    "throughput after stop should stay {at_stop}, later {later}"
                );
                assert!(at_stop > 0.0, "finished run should report throughput");
            })
        },
        &mut event_log,
    )
    .await
    .expect("run_scenario");
}

#[tokio::test]
async fn open_model_pause_is_excluded_from_latency() {
    let mut context = Context::new();
    let mut event_log = EventLog::new();

    run_scenario(
        &mut context,
        "load-pause-latency",
        |scenario_context| {
            Box::pin(async move {
                // Given an open-model run whose work is immediate
                let profile = LoadProfile::open_model()
                    .phase(LoadPhase::constant(
                        Duration::from_millis(400),
                        Rate::per_second(20.0),
                    ))
                    .workers(4)
                    .max_workers(4)
                    .build()
                    .expect("profile");
                let handle = scenario_context
                    .start_load("pause", profile, || async { Ok::<(), &str>(()) })
                    .await
                    .expect("start_load");
                tokio::time::sleep(Duration::from_millis(40)).await;
                // When the run pauses for 300 ms and then resumes
                handle.pause();
                tokio::time::sleep(Duration::from_millis(300)).await;
                handle.resume();
                let metrics = handle.stop().await.expect("stop");
                // Then p99 stays well below the pause duration
                assert!(
                    metrics.successful_operations() > 0,
                    "paused run should still complete iterations"
                );
                assert!(
                    metrics.p99() < Duration::from_millis(150),
                    "pause must not be charged as latency, p99 {:?}",
                    metrics.p99()
                );
            })
        },
        &mut event_log,
    )
    .await
    .expect("run_scenario");
}

#[tokio::test]
async fn queued_open_model_pause_is_excluded_from_latency() {
    let mut context = Context::new();
    let mut event_log = EventLog::new();

    run_scenario(
        &mut context,
        "load-queued-pause-latency",
        |scenario_context| {
            Box::pin(async move {
                // Given one slow worker, so the second arrival waits behind the first
                let profile = LoadProfile::open_model()
                    .phase(LoadPhase::constant(
                        Duration::from_millis(150),
                        Rate::per_second(10.0),
                    ))
                    .workers(1)
                    .max_workers(1)
                    .on_saturation(SaturationPolicy::Queue)
                    .build()
                    .expect("profile");
                let handle = scenario_context
                    .start_load("queued-pause", profile, || async {
                        tokio::time::sleep(Duration::from_millis(600)).await;
                        Ok::<(), &str>(())
                    })
                    .await
                    .expect("start_load");
                tokio::time::sleep(Duration::from_millis(50)).await;
                // When the run pauses for 400 ms while the second arrival is queued
                handle.pause();
                tokio::time::sleep(Duration::from_millis(400)).await;
                handle.resume();
                let metrics = handle.stop().await.expect("stop");
                // Then the queued wait excludes the pause: ~100 ms queue + 600 ms work
                assert!(
                    metrics.successful_operations() >= 2,
                    "queued run should complete both arrivals, got {}",
                    metrics.successful_operations()
                );
                assert!(
                    metrics.p99() < Duration::from_millis(900),
                    "queued pause must not be charged as latency, p99 {:?}",
                    metrics.p99()
                );
            })
        },
        &mut event_log,
    )
    .await
    .expect("run_scenario");
}

#[tokio::test]
async fn open_model_slow_iteration_finishes_within_the_drain_grace() {
    let mut context = Context::new();

    // Given an open-model profile of 100 ms whose single iteration takes 1 s, within the 5 s grace
    let profile = LoadProfile::open_model()
        .phase(LoadPhase::constant(
            Duration::from_millis(100),
            Rate::per_second(10.0),
        ))
        .workers(1)
        .max_workers(1)
        .build()
        .expect("profile");
    // Wall clock, because throughput's run window uses `std::time::Instant`.
    let started = std::time::Instant::now();
    let handle = context
        .start_load("slow-drain", profile, || async {
            tokio::time::sleep(Duration::from_secs(1)).await;
            Ok::<(), &str>(())
        })
        .await
        .expect("start_load");

    // When the run is stopped after the profile ends
    let metrics = handle.stop().await.expect("stop");

    // Then stop waited for the slow iteration and recorded it as a success
    assert!(
        started.elapsed() >= Duration::from_secs(1),
        "stop returned before the slow iteration finished ({:?})",
        started.elapsed()
    );
    assert_eq!(metrics.successful_operations(), 1);
    assert_eq!(metrics.failed_operations(), 0);
    // And throughput uses the window that includes the drain, so one completion over ~1 s
    assert!(
        metrics.throughput() < 2.0,
        "throughput should include the 1 s drain, got {}",
        metrics.throughput()
    );
}

#[tokio::test(start_paused = true)]
async fn open_model_hung_iteration_is_aborted_after_the_drain_grace_and_recorded() {
    let mut context = Context::new();
    let mut event_log = EventLog::new();

    run_scenario(
        &mut context,
        "load-hung-drain",
        |scenario_context| {
            Box::pin(async move {
                // Given an open-model profile whose iteration never finishes
                let profile = LoadProfile::open_model()
                    .phase(LoadPhase::constant(
                        Duration::from_millis(100),
                        Rate::per_second(10.0),
                    ))
                    .workers(1)
                    .max_workers(1)
                    .build()
                    .expect("profile");
                let started = tokio::time::Instant::now();
                let handle = scenario_context
                    .start_load("hung-drain", profile, || async {
                        tokio::time::sleep(Duration::from_secs(3600)).await;
                        Ok::<(), &str>(())
                    })
                    .await
                    .expect("start_load");

                // When the run is stopped after the profile ends
                let metrics = handle.stop().await.expect("stop");

                // Then stop returned once the grace period expired, and the aborted iteration
                // is recorded as a failure
                let elapsed = started.elapsed();
                assert!(
                    elapsed >= Duration::from_secs(5) && elapsed < Duration::from_secs(60),
                    "drain was not bounded by the grace period ({elapsed:?})"
                );
                assert_eq!(metrics.successful_operations(), 0);
                assert_eq!(metrics.failed_operations(), 1);
            })
        },
        &mut event_log,
    )
    .await
    .expect("run_scenario");

    // And the timeline names the aborted iteration
    assert!(
        event_log.events().any(|event| event
            .message
            .contains("iteration aborted before it completed")),
        "expected an aborted-iteration timeline row"
    );
}

#[tokio::test(start_paused = true)]
async fn dropping_a_handle_during_the_open_model_drain_aborts_the_iteration() {
    struct DropFlag(Arc<std::sync::atomic::AtomicBool>);
    impl Drop for DropFlag {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    let mut context = Context::new();

    // Given an open-model run whose iteration never finishes, so the driver waits in its drain
    let iteration_dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let flag = Arc::new(DropFlag(iteration_dropped.clone()));
    let profile = LoadProfile::open_model()
        .phase(LoadPhase::constant(
            Duration::from_millis(100),
            Rate::per_second(10.0),
        ))
        .workers(1)
        .max_workers(1)
        .build()
        .expect("profile");
    let handle = context
        .start_load("drop-drain", profile, move || {
            let _flag = flag.clone();
            async {
                tokio::time::sleep(Duration::from_secs(3600)).await;
                Ok::<(), &str>(())
            }
        })
        .await
        .expect("start_load");
    let metrics = handle.metrics();
    tokio::time::sleep(Duration::from_millis(500)).await;

    // When the handle is dropped while the driver drains
    drop(handle);
    tokio::time::sleep(Duration::from_secs(12)).await;

    // Then the hung iteration was aborted instead of being left running
    assert!(
        iteration_dropped.load(Ordering::SeqCst),
        "iteration kept running after the handle was dropped during the drain"
    );
    assert_eq!(metrics.failed_operations(), 1);
}
