//! Pause clock for a load run: whether new work may start, and how long the run has been paused.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;
use std::time::Duration;

use tokio::time::Instant;

/// Pause state of one load run.
///
/// When [`LoadHandle::pause`](super::LoadHandle::pause) is called, this clock stops new arrivals
/// and records the paused intervals so open-model latency can exclude them.
pub(super) struct PauseClock {
    paused: AtomicBool,
    intervals: Mutex<Vec<PauseInterval>>,
}

struct PauseInterval {
    started: Instant,
    ended: Option<Instant>,
}

impl PauseClock {
    pub(super) fn new() -> Self {
        Self {
            paused: AtomicBool::new(false),
            intervals: Mutex::new(Vec::new()),
        }
    }

    /// Leaves the run paused so schedulers do not start new work.
    pub(super) fn pause(&self) {
        if self
            .paused
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            self.intervals
                .lock()
                .expect("pause intervals")
                .push(PauseInterval {
                    started: Instant::now(),
                    ended: None,
                });
        }
    }

    /// Leaves the run active so schedulers may start new work again.
    pub(super) fn resume(&self) {
        if self
            .paused
            .compare_exchange(true, false, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            if let Some(interval) = self.intervals.lock().expect("pause intervals").last_mut() {
                interval.ended = Some(Instant::now());
            }
        }
    }

    /// Answers whether new work must wait.
    pub(super) fn is_paused(&self) -> bool {
        self.paused.load(Ordering::Acquire)
    }

    /// Answers how much of `[start, end]` the run spent paused.
    pub(super) fn paused_duration_between(&self, start: Instant, end: Instant) -> Duration {
        if end <= start {
            return Duration::ZERO;
        }
        let now = Instant::now();
        let mut paused = Duration::ZERO;
        for interval in self.intervals.lock().expect("pause intervals").iter() {
            let interval_end = interval.ended.unwrap_or(now);
            let overlap_start = interval.started.max(start);
            let overlap_end = interval_end.min(end);
            if overlap_end > overlap_start {
                paused += overlap_end.saturating_duration_since(overlap_start);
            }
        }
        paused
    }
}
