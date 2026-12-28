//! Running one unit of load work and recording what happened.

use std::future::Future;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::Arc;
use std::time::Instant;

use crate::event::Event;
use crate::load::metrics::{LoadMetrics, LoadMetricsAccumulator};
use crate::load::RecoveryConfig;

use super::events::try_emit_load_event;
use super::pause::PauseClock;

/// Which scheduler started an iteration, so failure rows can name it.
#[derive(Debug, Clone, Copy)]
pub(super) enum IterationOrigin {
    /// An open-model arrival.
    Arrival,
    /// One loop of a closed-model virtual user, by index.
    VirtualUser(usize),
}

/// Times each iteration, records its outcome, and raises the error-rate alert.
///
/// Shared by every spawned iteration of a run behind one `Arc`, so starting an iteration clones a
/// pointer instead of the metrics, event sink, and alert configuration separately.
pub(super) struct IterationRecorder {
    load_name: String,
    metrics: Arc<LoadMetricsAccumulator>,
    events: Option<std::sync::mpsc::Sender<Event>>,
    error_rate_alert_band: AtomicU8,
    alerting: RecoveryConfig,
    paused: Arc<PauseClock>,
}

impl IterationRecorder {
    /// Recorder for one run; `alerting` supplies the rolling window and alert threshold.
    pub(super) fn new(
        load_name: String,
        metrics: Arc<LoadMetricsAccumulator>,
        events: Option<std::sync::mpsc::Sender<Event>>,
        alerting: RecoveryConfig,
        paused: Arc<PauseClock>,
    ) -> Self {
        Self {
            load_name,
            metrics,
            events,
            error_rate_alert_band: AtomicU8::new(0),
            alerting,
            paused,
        }
    }

    /// Name the run was started with.
    pub(super) fn load_name(&self) -> &str {
        &self.load_name
    }

    /// Counters shared with the [`LoadHandle`](crate::load::LoadHandle).
    pub(super) fn metrics(&self) -> &Arc<LoadMetricsAccumulator> {
        &self.metrics
    }

    /// Timeline sink for this run, when the scenario provided one.
    pub(super) fn events(&self) -> Option<&std::sync::mpsc::Sender<Event>> {
        self.events.as_ref()
    }

    /// Run `work` once and record its latency and outcome.
    ///
    /// `scheduled_at` is when an open-model arrival was due. Latency then runs from that moment to
    /// completion, so the time the arrival waited for a worker (and any scheduler lag) is part of
    /// it, which avoids coordinated omission; the work alone is recorded as service time.
    /// Closed-model iterations pass `None`: their latency is their service time.
    ///
    /// A failure also adds a timeline row naming `origin`. Afterwards the rolling error rate is
    /// compared with the alert threshold, emitting a row only when it crosses upward.
    pub(super) async fn run<E, F, Fut>(
        &self,
        work: &F,
        origin: IterationOrigin,
        scheduled_at: Option<tokio::time::Instant>,
    ) where
        F: Fn() -> Fut,
        Fut: Future<Output = Result<(), E>>,
        E: std::fmt::Display,
    {
        let queue_delay = scheduled_at
            .map(|scheduled| {
                let started = tokio::time::Instant::now();
                started
                    .saturating_duration_since(scheduled)
                    .saturating_sub(self.paused.paused_duration_between(scheduled, started))
            })
            .unwrap_or_default();
        let start = Instant::now();
        let result = work().await;
        let completed_at = Instant::now();
        let service_time = completed_at.saturating_duration_since(start);
        let latency = service_time + queue_delay;
        match result {
            Ok(()) => self
                .metrics
                .record_success_timed(completed_at, latency, service_time),
            Err(error) => {
                self.metrics
                    .record_failure_timed(completed_at, latency, service_time);
                let message = match origin {
                    IterationOrigin::Arrival => format!("iteration failed: {error}"),
                    IterationOrigin::VirtualUser(index) => {
                        format!("vu {index} iteration failed: {error}")
                    }
                };
                try_emit_load_event(self.events(), &self.load_name, message);
            }
        }
        self.emit_error_rate_alert_on_upward_crossing();
    }

    /// Record an open-model iteration that was aborted before it completed as a failure, with
    /// latency from its scheduled arrival until the abort, and add a timeline row for it.
    pub(super) fn record_aborted(&self, scheduled_at: tokio::time::Instant) {
        let aborted_at = Instant::now();
        let aborted_at_tokio = tokio::time::Instant::now();
        let latency = aborted_at_tokio
            .saturating_duration_since(scheduled_at)
            .saturating_sub(
                self.paused
                    .paused_duration_between(scheduled_at, aborted_at_tokio),
            );
        self.metrics
            .record_failure_timed(aborted_at, latency, latency);
        try_emit_load_event(
            self.events(),
            &self.load_name,
            "iteration aborted before it completed",
        );
        self.emit_error_rate_alert_on_upward_crossing();
    }

    fn emit_error_rate_alert_on_upward_crossing(&self) {
        let snapshot = LoadMetrics::new(self.metrics.clone());
        if snapshot.successful_operations() + snapshot.failed_operations() == 0 {
            return;
        }
        let rate = snapshot.error_rate_in_window(self.alerting.rolling_window);
        let alert = self.alerting.alert_threshold;
        let above = rate > alert;
        let previously_above = self.error_rate_alert_band.load(Ordering::Acquire) == 1;
        if above && !previously_above {
            self.error_rate_alert_band.store(1, Ordering::Release);
            try_emit_load_event(
                self.events(),
                &self.load_name,
                format!(
                    "error rate crossed above {:.0}% (rolling {:?})",
                    alert * 100.0,
                    self.alerting.rolling_window
                ),
            );
        } else if !above && previously_above {
            self.error_rate_alert_band.store(0, Ordering::Release);
        }
    }
}
