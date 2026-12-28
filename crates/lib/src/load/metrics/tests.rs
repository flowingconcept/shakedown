//! Unit tests for bucketed histograms, warmup exclusion, and concurrent recording.

use std::sync::Arc;
use std::sync::Barrier;
use std::thread;
use std::time::{Duration, Instant};

use super::{LoadMetrics, LoadMetricsAccumulator};

#[test]
fn set_warmup_end_records_wall_time() {
    let accumulator = LoadMetricsAccumulator::default();
    let instant = Instant::now();
    accumulator.set_warmup_end(instant);
    assert_eq!(accumulator.warmup_end_snapshot(), Some(instant));
}

#[test]
fn total_is_sum_of_outcomes() {
    let accumulator = Arc::new(LoadMetricsAccumulator::default());
    accumulator.record_success(Instant::now(), Duration::from_millis(1));
    accumulator.record_success(Instant::now(), Duration::from_millis(1));
    accumulator.record_failure(Instant::now(), Duration::from_millis(1));
    accumulator.record_dropped(Instant::now());
    assert_eq!(accumulator.total_iterations(), 4);
    let snapshot = LoadMetrics::new(accumulator);
    assert_eq!(snapshot.total_iterations(), 4);
}

#[test]
fn percentile_tracks_injected_latencies() {
    let epoch = Instant::now();
    let accumulator = Arc::new(LoadMetricsAccumulator::new_with_epoch(epoch));
    for index in 0..100u64 {
        let completion = epoch + Duration::from_millis(index);
        accumulator.record_success(completion, Duration::from_micros(1000 + index * 100));
    }
    let metrics = LoadMetrics::new(accumulator);
    assert!(metrics.p50() > Duration::ZERO);
    assert!(metrics.p99() >= metrics.p50());
    assert!(metrics.max_latency() >= metrics.min_latency());
}

#[test]
fn windowed_queries_use_buckets() {
    let epoch = Instant::now();
    let accumulator = Arc::new(LoadMetricsAccumulator::new_with_epoch(epoch));
    // Bucket 0: 0..100ms
    accumulator.record_success(epoch + Duration::from_millis(10), Duration::from_millis(2));
    accumulator.record_failure(epoch + Duration::from_millis(20), Duration::from_millis(8));
    // Bucket 1: 100..200ms
    accumulator.record_success(
        epoch + Duration::from_millis(150),
        Duration::from_millis(50),
    );

    let metrics = LoadMetrics::new(accumulator);
    let w0 = epoch..(epoch + Duration::from_millis(99));
    assert!((metrics.error_rate_during(&w0) - 0.5).abs() < f64::EPSILON);
    let w1 = epoch..(epoch + Duration::from_millis(200));
    assert!((metrics.error_rate_during(&w1) - 1.0 / 3.0).abs() < 0.01);

    let throughput_window = epoch + Duration::from_millis(100)..epoch + Duration::from_millis(200);
    assert!((metrics.throughput_during(&throughput_window) - 10.0).abs() < 1.0); // 1 op / 0.1s

    let p99_early = metrics.p99_during(&(epoch..(epoch + Duration::from_millis(90))));
    let p99_late = metrics
        .p99_during(&(epoch + Duration::from_millis(100)..epoch + Duration::from_millis(200)));
    assert!(p99_late > p99_early || p99_early.is_zero());
}

#[test]
fn p99_after_excludes_earlier_buckets() {
    let epoch = Instant::now();
    let accumulator = Arc::new(LoadMetricsAccumulator::new_with_epoch(epoch));
    accumulator.record_success(epoch + Duration::from_millis(10), Duration::from_nanos(100));
    accumulator.record_success(
        epoch + Duration::from_millis(250),
        Duration::from_millis(10),
    );
    let metrics = LoadMetrics::new(accumulator);
    let after = epoch + Duration::from_millis(200);
    assert!(metrics.p99_after(after) >= Duration::from_millis(10));
}

#[test]
fn recovery_and_burst_track_fail_success_sequence() {
    let epoch = Instant::now();
    let accumulator = Arc::new(LoadMetricsAccumulator::new_with_epoch(epoch));
    let t0 = epoch + Duration::from_millis(10);
    let t1 = epoch + Duration::from_millis(20);
    let t2 = epoch + Duration::from_millis(30);
    accumulator.record_failure(t0, Duration::from_micros(100));
    accumulator.record_failure(t1, Duration::from_micros(100));
    accumulator.record_success(t2, Duration::from_micros(50));
    let metrics = LoadMetrics::new(accumulator);
    assert_eq!(
        metrics.error_burst_duration(),
        Some(Duration::from_millis(10))
    );
    assert_eq!(metrics.recovery_time(), Some(Duration::from_millis(10)));
}

#[test]
fn concurrent_record_safety() {
    let accumulator = Arc::new(LoadMetricsAccumulator::default());
    let barrier = Arc::new(Barrier::new(32));
    let mut handles = Vec::new();
    for _ in 0..32 {
        let accumulator = accumulator.clone();
        let barrier = barrier.clone();
        handles.push(thread::spawn(move || {
            barrier.wait();
            for _ in 0..1000 {
                accumulator.record_success(Instant::now(), Duration::from_nanos(500));
            }
        }));
    }
    for handle in handles {
        handle.join().expect("thread");
    }
    let metrics = LoadMetrics::new(accumulator);
    assert_eq!(metrics.successful_operations(), 32_000);
    assert_eq!(metrics.total_iterations(), 32_000);
}

/// Warmup traffic in bucket 0; steady in bucket 1+; `warmup_end` at bucket boundary.
#[test]
fn warmup_exclusion_uses_post_warmup_buckets_only() {
    // Given high-latency samples in bucket 0 and low-latency in bucket 1 with warmup_end at 100ms
    let epoch = Instant::now();
    let accumulator = Arc::new(LoadMetricsAccumulator::new_with_epoch(epoch));
    // Bucket 0 (0..100ms): high latency "warmup" completions
    for _ in 0..5 {
        accumulator.record_success(epoch + Duration::from_millis(10), Duration::from_millis(90));
    }
    // Bucket 1 (100..200ms): low latency steady state
    for _ in 0..10 {
        accumulator.record_success(epoch + Duration::from_millis(150), Duration::from_millis(1));
    }
    let warmup_end = epoch + Duration::from_millis(100);
    accumulator.set_warmup_end(warmup_end);
    // Ensure wall `Instant::now()` is past `warmup_end` so steady-state throughput uses a positive window.
    thread::sleep(Duration::from_millis(120));

    // When we query default (steady-state) vs including_warmup
    let steady = LoadMetrics::new(accumulator.clone());
    // Then steady counts and percentiles reflect only post-warmup traffic
    assert_eq!(steady.successful_operations(), 10);
    assert_eq!(steady.failed_operations(), 0);
    assert_eq!(steady.dropped_iterations(), 0);
    assert_eq!(steady.total_iterations(), 10);
    assert_eq!(steady.error_rate(), 0.0);
    assert!(
        steady.p99() < Duration::from_millis(50),
        "steady p99 should reflect ~1ms samples, got {:?}",
        steady.p99()
    );
    let upper = Duration::from_micros(1100);
    assert!(
        steady.min_latency() <= upper && steady.min_latency() >= Duration::from_micros(900),
        "steady min_latency ~1ms, got {:?}",
        steady.min_latency()
    );
    assert!(
        steady.max_latency() <= upper && steady.max_latency() >= Duration::from_micros(900),
        "steady max_latency ~1ms, got {:?}",
        steady.max_latency()
    );

    // And full-run view includes warmup samples in totals and tail latency
    let full = steady.including_warmup();
    assert_eq!(full.successful_operations(), 15);
    assert_eq!(full.total_iterations(), 15);
    assert!(
        full.p99() >= Duration::from_millis(80),
        "including_warmup p99 should reflect 90ms samples, got {:?}",
        full.p99()
    );
}

#[test]
fn warmup_exclusion_error_rate_uses_post_warmup_completions_only() {
    // Given failures only in the warmup bucket and successes after warmup_end
    let epoch = Instant::now();
    let accumulator = Arc::new(LoadMetricsAccumulator::new_with_epoch(epoch));
    for _ in 0..4 {
        accumulator.record_failure(epoch + Duration::from_millis(20), Duration::from_millis(1));
    }
    for _ in 0..6 {
        accumulator.record_success(epoch + Duration::from_millis(150), Duration::from_millis(1));
    }
    accumulator.set_warmup_end(epoch + Duration::from_millis(100));
    // When we read steady-state error rate vs full run
    let steady = LoadMetrics::new(accumulator);
    // Then steady error rate ignores warmup failures
    assert_eq!(steady.error_rate(), 0.0);
    assert_eq!(steady.including_warmup().error_rate(), 4.0 / 10.0);
}

#[test]
fn warmup_exclusion_counts_drops_in_steady_buckets_only() {
    // Given drops in warmup and one success after warmup_end
    let epoch = Instant::now();
    let accumulator = Arc::new(LoadMetricsAccumulator::new_with_epoch(epoch));
    accumulator.record_dropped(epoch + Duration::from_millis(10));
    accumulator.record_dropped(epoch + Duration::from_millis(20));
    accumulator.record_success(
        epoch + Duration::from_millis(150),
        Duration::from_nanos(100),
    );
    accumulator.set_warmup_end(epoch + Duration::from_millis(100));
    // When we read steady vs full totals
    let steady = LoadMetrics::new(accumulator);
    // Then steady excludes warmup drops
    assert_eq!(steady.dropped_iterations(), 0);
    assert_eq!(steady.total_iterations(), 1);
    assert_eq!(steady.including_warmup().dropped_iterations(), 2);
    assert_eq!(steady.including_warmup().total_iterations(), 3);
}

#[test]
fn without_warmup_end_aggregate_path_matches_global_histogram() {
    // Given no warmup_end recorded
    let epoch = Instant::now();
    let accumulator = Arc::new(LoadMetricsAccumulator::new_with_epoch(epoch));
    accumulator.record_success(epoch + Duration::from_millis(10), Duration::from_millis(5));
    accumulator.record_success(epoch + Duration::from_millis(20), Duration::from_millis(5));
    let metrics = LoadMetrics::new(accumulator.clone());
    // When we compare default view to including_warmup
    let including = metrics.including_warmup();
    // Then aggregates are identical
    assert_eq!(metrics.p50(), including.p50());
    assert_eq!(
        metrics.successful_operations(),
        including.successful_operations()
    );
}

#[test]
fn throughput_steady_matches_completed_over_elapsed_since_warmup_end() {
    // Given steady completions after warmup_end and a short sleep for wall time
    let epoch = Instant::now();
    let accumulator = Arc::new(LoadMetricsAccumulator::new_with_epoch(epoch));
    for _ in 0..10 {
        accumulator.record_success(epoch + Duration::from_millis(150), Duration::from_micros(1));
    }
    let warmup_end = epoch + Duration::from_millis(100);
    accumulator.set_warmup_end(warmup_end);
    thread::sleep(Duration::from_millis(150));
    // When we read throughput()
    let metrics = LoadMetrics::new(accumulator);
    let elapsed = Instant::now().saturating_duration_since(warmup_end);
    // Then it approximates completed / elapsed since warmup_end
    assert!(
        !elapsed.is_zero(),
        "wall clock must be past warmup_end for throughput denominator"
    );
    let expected = 10.0 / elapsed.as_secs_f64();
    assert!(
        (metrics.throughput() - expected).abs() < expected * 0.35,
        "throughput {:?} expected ~{} (elapsed {:?})",
        metrics.throughput(),
        expected,
        elapsed
    );
}

#[test]
fn p999_and_quantile_read_the_success_histogram() {
    // Given 1..=1000 µs successful samples
    let epoch = Instant::now();
    let accumulator = Arc::new(LoadMetricsAccumulator::new_with_epoch(epoch));
    for micros in 1..=1000u64 {
        accumulator.record_success(epoch, Duration::from_micros(micros));
    }
    let metrics = LoadMetrics::new(accumulator);
    // When we read p99.9 and arbitrary quantiles
    let p999 = metrics.p999();
    assert!(
        p999 >= Duration::from_micros(995) && p999 <= Duration::from_micros(1001),
        "p99.9 of 1..=1000 µs should be ~999 µs, got {p999:?}"
    );
    assert_eq!(metrics.quantile(0.5), metrics.p50());
    assert_eq!(metrics.quantile(0.99), metrics.p99());
    assert_eq!(metrics.quantile(0.999), p999);
    // Then p99.9 tracks the success histogram, out-of-range fractions clamp, and NaN reads as the maximum
    // Out-of-range fractions are clamped; a non-finite quantile reads as the histogram maximum.
    assert_eq!(metrics.quantile(1.5), metrics.quantile(1.0));
    assert_eq!(metrics.quantile(-1.0), metrics.quantile(0.0));
    assert_eq!(metrics.quantile(f64::NAN), metrics.quantile(1.0));
    assert_ne!(metrics.quantile(f64::NAN), metrics.quantile(0.0));
}

#[test]
fn quantiles_are_zero_without_samples() {
    // Given a metrics snapshot with no recorded iterations
    let metrics = LoadMetrics::new(Arc::new(LoadMetricsAccumulator::new()));
    // When we read every public latency quantile
    // Then each quantile is zero because there is no sample
    assert_eq!(metrics.p999(), Duration::ZERO);
    assert_eq!(metrics.quantile(0.5), Duration::ZERO);
    assert_eq!(metrics.service_time_quantile(0.5), Duration::ZERO);
    assert_eq!(metrics.failure_latency_quantile(0.5), Duration::ZERO);
}

#[test]
fn fast_failures_do_not_pull_success_latency_down() {
    // Given equal numbers of 10 ms successes and 1 µs failures
    let epoch = Instant::now();
    let accumulator = Arc::new(LoadMetricsAccumulator::new_with_epoch(epoch));
    for _ in 0..100 {
        accumulator.record_success(epoch, Duration::from_millis(10));
        accumulator.record_failure(epoch, Duration::from_micros(1));
    }
    // When we snapshot the run
    let metrics = LoadMetrics::new(accumulator);
    // Then success latency stays on the 10 ms samples
    assert_eq!(metrics.successful_operations(), 100);
    assert_eq!(metrics.failed_operations(), 100);
    assert!((metrics.error_rate() - 0.5).abs() < f64::EPSILON);
    for latency in [
        metrics.p50(),
        metrics.p99(),
        metrics.min_latency(),
        metrics.max_latency(),
    ] {
        assert!(
            latency >= Duration::from_micros(9_990) && latency <= Duration::from_micros(10_010),
            "success latency must ignore the 1 µs failures, got {latency:?}"
        );
    }
    let failure_p50 = metrics.failure_latency_quantile(0.5);
    assert!(
        failure_p50 <= Duration::from_micros(2),
        "failure latency kept separately, got {failure_p50:?}"
    );
}

#[test]
fn steady_state_percentiles_ignore_failures_too() {
    // Given warmup exclusion and mixed success/failure samples in the steady window
    let epoch = Instant::now();
    let accumulator = Arc::new(LoadMetricsAccumulator::new_with_epoch(epoch));
    let steady = epoch + Duration::from_millis(250);
    accumulator.set_warmup_end(epoch + Duration::from_millis(200));
    for _ in 0..50 {
        accumulator.record_success(steady, Duration::from_millis(20));
        accumulator.record_failure(steady, Duration::from_micros(5));
    }
    // When we read the steady-state success percentiles
    let metrics = LoadMetrics::new(accumulator);
    let p50 = metrics.p50();
    // Then the 5 µs failures do not pull the success window down
    assert!(
        p50 >= Duration::from_micros(19_980) && p50 <= Duration::from_micros(20_020),
        "steady-state p50 should be ~20 ms, got {p50:?}"
    );
    let windowed = metrics.p99_during(&(epoch..steady + Duration::from_millis(1)));
    assert!(
        windowed >= Duration::from_micros(19_980),
        "got {windowed:?}"
    );
}

#[test]
fn latency_includes_queueing_while_service_time_does_not() {
    // Given a success whose scheduled latency is 50 ms and whose service time is 5 ms
    let epoch = Instant::now();
    let accumulator = Arc::new(LoadMetricsAccumulator::new_with_epoch(epoch));
    accumulator.record_success_timed(epoch, Duration::from_millis(50), Duration::from_millis(5));
    // When we read latency and service-time p50
    let metrics = LoadMetrics::new(accumulator);
    let latency = metrics.p50();
    let service = metrics.service_time_quantile(0.5);
    // Then latency is ~50 ms from the scheduled arrival, while service time is ~5 ms
    assert!(
        latency >= Duration::from_micros(49_950) && latency <= Duration::from_micros(50_050),
        "latency from scheduled arrival, got {latency:?}"
    );
    assert!(
        service >= Duration::from_micros(4_995) && service <= Duration::from_micros(5_005),
        "service time excludes the wait, got {service:?}"
    );
}

#[test]
fn throughput_window_ends_when_the_run_ends() {
    // Given 100 completions in a 1 s run that ended 2 s ago
    let epoch = Instant::now() - Duration::from_secs(3);
    let accumulator = Arc::new(LoadMetricsAccumulator::new_with_epoch(epoch));
    for _ in 0..100 {
        accumulator.record_success(epoch + Duration::from_millis(500), Duration::from_millis(1));
    }
    accumulator.set_run_end(epoch + Duration::from_secs(1));
    // A later end does not move the window once the run has ended.
    accumulator.set_run_end(epoch + Duration::from_secs(2));
    // When we read throughput three seconds after the run started
    let metrics = LoadMetrics::new(accumulator);
    let throughput = metrics.throughput();
    // Then the window is the 1 s run, so 100 completions still read ~100/s
    assert!(
        (99.0..=101.0).contains(&throughput),
        "100 completions over a 1 s run should read ~100/s even 3 s later, got {throughput}"
    );
}

#[test]
fn queued_latency_above_sixty_seconds_stays_in_percentiles() {
    // Given a successful open-model iteration whose scheduled-to-complete latency is 90 seconds
    let epoch = Instant::now();
    let accumulator = Arc::new(LoadMetricsAccumulator::new_with_epoch(epoch));
    accumulator.record_success(epoch, Duration::from_secs(90));
    let metrics = LoadMetrics::new(accumulator);
    // When we read p99 and max latency
    let p99 = metrics.p99();
    // Then the 90-second sample is present instead of being dropped by a 60-second histogram bound
    assert!(
        p99 >= Duration::from_secs(89) && p99 <= Duration::from_secs(91),
        "p99 should keep a 90 s success, got {p99:?}"
    );
    assert!(metrics.max_latency() >= Duration::from_secs(89));
}

#[test]
fn latency_above_one_hour_stays_in_percentiles() {
    // Given a successful iteration whose latency is two hours
    let epoch = Instant::now();
    let accumulator = Arc::new(LoadMetricsAccumulator::new_with_epoch(epoch));
    accumulator.record_success(epoch, Duration::from_secs(2 * 60 * 60));
    let metrics = LoadMetrics::new(accumulator);
    // When we read p99 and the report histogram
    let p99 = metrics.p99();
    let histogram = metrics.clone_latency_histogram_for_report();
    // Then the two-hour sample is present instead of being dropped by a one-hour bound
    assert!(
        p99 >= Duration::from_secs(2 * 60 * 60 - 60)
            && p99 <= Duration::from_secs(2 * 60 * 60 + 60),
        "p99 should keep a 2 h success, got {p99:?}"
    );
    assert_eq!(histogram.len(), 1);
    assert!(metrics.max_latency() >= Duration::from_secs(2 * 60 * 60 - 1));
}

#[test]
fn service_and_failure_quantiles_use_the_steady_state_window() {
    // Given slow warmup samples and faster steady-state samples after warmup ends
    let epoch = Instant::now();
    let accumulator = Arc::new(LoadMetricsAccumulator::new_with_epoch(epoch));
    accumulator.record_success_timed(
        epoch + Duration::from_millis(10),
        Duration::from_millis(50),
        Duration::from_millis(50),
    );
    accumulator.record_failure(epoch + Duration::from_millis(20), Duration::from_millis(80));
    accumulator.set_warmup_end(epoch + Duration::from_millis(200));
    accumulator.record_success_timed(
        epoch + Duration::from_millis(250),
        Duration::from_millis(5),
        Duration::from_millis(5),
    );
    accumulator.record_failure(epoch + Duration::from_millis(260), Duration::from_millis(8));
    let metrics = LoadMetrics::new(accumulator);
    // When we read service-time and failure-latency quantiles
    let service = metrics.service_time_quantile(0.5);
    let failure = metrics.failure_latency_quantile(0.5);
    // Then both ignore the warmup window, matching p50
    assert!(
        service >= Duration::from_micros(4_990) && service <= Duration::from_micros(5_010),
        "steady-state service p50 should be ~5 ms, got {service:?}"
    );
    assert!(
        failure >= Duration::from_micros(7_990) && failure <= Duration::from_micros(8_010),
        "steady-state failure p50 should be ~8 ms, got {failure:?}"
    );
}

#[test]
fn throughput_uses_now_while_the_run_is_active() {
    // Given 100 completions in a run that started about 2 s ago and is still active
    let epoch = Instant::now() - Duration::from_secs(2);
    let accumulator = Arc::new(LoadMetricsAccumulator::new_with_epoch(epoch));
    for _ in 0..100 {
        accumulator.record_success(epoch + Duration::from_millis(500), Duration::from_millis(1));
    }
    // When we read throughput before the run ends
    let throughput = LoadMetrics::new(accumulator).throughput();
    // Then the window is wall time until now, so the rate is about 50/s
    assert!(
        (40.0..=51.0).contains(&throughput),
        "100 completions over ~2 s of an active run, got {throughput}"
    );
}
