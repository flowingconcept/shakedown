//! JSON report round-trip and path convention tests.

use std::sync::Arc;
use std::time::Duration;

use crate::load::metrics::LoadMetricsAccumulator;
use crate::timeline::resolve_target_dir;

use super::{
    decode_report_histogram, read_load_run_report_from_path, write_load_run_report_to_path,
    write_report, LoadMetrics, LoadRunReport, ReportAssertion, ReportComparison,
    LOAD_RUN_REPORT_SCHEMA_VERSION,
};

#[test]
fn load_run_report_round_trip_file_and_histogram() {
    // Given metrics with assertions/comparison metadata attached
    let epoch = std::time::Instant::now();
    let accumulator = Arc::new(LoadMetricsAccumulator::new_with_epoch(epoch));
    accumulator.set_load_profile_summary("Constant(1s, 10 it/s)".to_string());
    for index in 0..30u64 {
        let completion = epoch + Duration::from_millis(index * 3);
        accumulator.record_success(completion, Duration::from_micros(400 + index * 20));
    }
    accumulator.record_failure(
        epoch + Duration::from_millis(100),
        Duration::from_millis(12),
    );
    accumulator.record_failure(
        epoch + Duration::from_millis(110),
        Duration::from_millis(18),
    );
    let metrics = LoadMetrics::new(accumulator);
    metrics.set_report_assertions(vec![ReportAssertion {
        metric: "p99".to_string(),
        measured: "1.20ms".to_string(),
        threshold: "<= 5.00ms".to_string(),
        passed: true,
    }]);
    metrics.set_report_comparison(ReportComparison {
        baseline_name: "main".to_string(),
        passed: true,
        tolerance_percent: 0.05,
        metrics: vec![crate::load::ReportComparisonMetric {
            name: "p99".to_string(),
            baseline_value: "1.00ms".to_string(),
            current_value: "1.10ms".to_string(),
            change_pct: 0.1,
            threshold_pct: 0.05,
            passed: true,
        }],
    });

    let temp = std::env::temp_dir().join(format!(
        "shakedown-load-report-test-{}.json",
        std::process::id()
    ));
    let report =
        LoadRunReport::from_load_metrics(&metrics, "checkout", "scenario_a").expect("build report");
    // When we write JSON to a temp file and read it back
    write_load_run_report_to_path(&report, &temp).expect("write");
    let loaded = read_load_run_report_from_path(&temp).expect("read");

    // Then scalar fields, optional blocks, and histogram length match
    assert_eq!(loaded.schema_version, LOAD_RUN_REPORT_SCHEMA_VERSION);
    assert_eq!(loaded.scenario_id, "scenario_a");
    assert_eq!(loaded.load_name, "checkout");
    assert_eq!(loaded.load_profile_summary, "Constant(1s, 10 it/s)");
    assert_eq!(loaded.metrics.successful_operations, 30);
    assert_eq!(loaded.metrics.failed_operations, 2);
    assert_eq!(loaded.metrics.total_iterations, 32);
    assert_eq!(
        loaded.metrics.failure_latency_p99_ns,
        metrics.failure_latency_quantile(0.99).as_nanos() as u64
    );
    assert!(loaded.metrics.failure_latency_p99_ns > 0);
    assert_eq!(loaded.metrics.p999_ns, metrics.p999().as_nanos() as u64);
    assert!(loaded.metrics.p999_ns > 0);
    assert_eq!(
        loaded.metrics.service_time_p99_ns,
        metrics.service_time_quantile(0.99).as_nanos() as u64
    );
    assert!(loaded
        .assertions
        .as_ref()
        .is_some_and(|rows| rows.len() == 1));
    assert!(loaded
        .comparison
        .as_ref()
        .is_some_and(|comparison| comparison.passed));

    let restored = decode_report_histogram(&loaded).expect("histogram");
    assert_eq!(restored.len(), 30);
    let from_live = metrics.clone_latency_histogram_for_report();
    assert_eq!(restored.len(), from_live.len());

    let _ = std::fs::remove_file(&temp);
}

#[test]
fn write_report_uses_target_shakedown_reports_path() {
    // Given minimal metrics
    let accumulator = Arc::new(LoadMetricsAccumulator::default());
    accumulator.record_success(std::time::Instant::now(), Duration::from_micros(100));
    let metrics = LoadMetrics::new(accumulator);
    // When we write via the conventional API
    let path = write_report(&metrics, "my_load", "s1").expect("write_report");
    // Then the path is under target/shakedown/reports and round-trips
    assert_eq!(
        path.file_name().and_then(|name| name.to_str()),
        Some("my_load.json")
    );
    assert_eq!(
        path.parent()
            .and_then(|parent| parent.file_name())
            .and_then(|name| name.to_str()),
        Some("s1")
    );
    assert!(
        path.strip_prefix(resolve_target_dir()).is_ok(),
        "report path should live under the workspace target directory"
    );
    let loaded = read_load_run_report_from_path(&path).expect("read back");
    assert_eq!(loaded.load_name, "my_load");
    let _ = std::fs::remove_file(&path);
}

#[test]
fn report_without_p999_ns_deserializes_as_zero() {
    // Given a JSON report written before `p999_ns` existed
    let json = r#"{
        "schema_version": 1,
        "scenario_id": "old",
        "load_name": "legacy",
        "timestamp": "2026-01-01T00:00:00Z",
        "duration_ms": 1000,
        "load_profile_summary": "Constant(1s, 1 it/s)",
        "metrics": {
            "total_iterations": 1,
            "successful_operations": 1,
            "failed_operations": 0,
            "dropped_iterations": 0,
            "error_rate": 0.0,
            "throughput": 1.0,
            "p50_ns": 1000,
            "p90_ns": 1000,
            "p95_ns": 1000,
            "p99_ns": 1000,
            "min_latency_ns": 1000,
            "max_latency_ns": 1000
        },
        "histogram_v2_base64": ""
    }"#;
    // When we deserialize that report
    let loaded: LoadRunReport = serde_json::from_str(json).expect("legacy report");
    // Then the missing p99.9 field reads as zero
    assert_eq!(loaded.metrics.p999_ns, 0);
    assert_eq!(loaded.metrics.p99_ns, 1000);
}
