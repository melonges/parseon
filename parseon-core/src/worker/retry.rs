use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use tokio::time::Instant;

use super::span::Progress;
use crate::monitor::Monitor;
use crate::ports::BlockRange;
use crate::{BlockNumber, Cursor, MonitorId};

pub(super) fn affects_monitor(error: &anyhow::Error, monitor: &Monitor) -> bool {
    if let Some(retention) = error.downcast_ref::<crate::ports::sink::RetentionExceeded>() {
        return monitor.delivery.subscription(monitor.id) == Some(retention.monitor_id);
    }
    error
        .downcast_ref::<super::span::MonitorRowsExceeded>()
        .is_none_or(|limit| limit.monitor_id == monitor.id)
}

struct Failure {
    generation: i64,
    range: BlockRange,
    prefix_end: Option<BlockNumber>,
    attempts: u32,
    retry_at: Instant,
    message: Arc<str>,
}

#[derive(Default)]
pub(super) struct RangeRetries {
    failures: HashMap<MonitorId, Failure>,
}

impl RangeRetries {
    pub(super) fn refresh(&mut self, monitors: &[Arc<Monitor>]) {
        self.failures.retain(|id, failure| {
            monitors.binary_search_by_key(id, |monitor| monitor.id).ok().is_some_and(|i| {
                let monitor = &monitors[i];
                failure.generation == monitor.generation
                    && failure.range.start() == monitor.next_block()
            })
        });
    }

    pub(super) fn prepare(
        &self,
        plan: &mut crate::scheduler::SpanPlan,
        monitors: &[Arc<Monitor>],
        progress: &[Progress],
    ) {
        let now = Instant::now();
        plan.monitor_indices.retain(|&i| {
            let from = Cursor(progress[i].cursor).next(monitors[i].start_block);
            if from != plan.from {
                return false;
            }
            let Some(end) = self.allowed_end(&monitors[i], from, plan.to, now) else {
                return false;
            };
            plan.to = end;
            true
        });
    }

    pub(super) fn allowed_end(
        &self,
        monitor: &Monitor,
        from: BlockNumber,
        to: BlockNumber,
        now: Instant,
    ) -> Option<BlockNumber> {
        let Some(failure) = self
            .failures
            .get(&monitor.id)
            .filter(|f| f.generation == monitor.generation && f.range.start() == from)
        else {
            return Some(to);
        };
        (now >= failure.retry_at).then_some(failure.prefix_end.map_or(to, |end| end.min(to)))
    }

    pub(super) fn record_failures(
        &mut self,
        failures: impl Iterator<Item = (Vec<usize>, anyhow::Error)>,
        monitors: &[Arc<Monitor>],
        progress: &[Progress],
        to: BlockNumber,
        interval: Duration,
    ) {
        for (members, error) in failures {
            let message = Arc::<str>::from(crate::status::safe_error_message(&error));
            let retention_height = error
                .downcast_ref::<crate::ports::sink::RetentionExceeded>()
                .map(|failure| failure.block_number);
            for i in members {
                let monitor = &monitors[i];
                let next = Cursor(progress[i].cursor).next(monitor.start_block);
                if let Some(range) = BlockRange::new(next, to)
                    && affects_monitor(&error, monitor)
                {
                    self.fail(monitor, range, interval, Arc::clone(&message), retention_height);
                }
            }
        }
    }

    fn fail(
        &mut self,
        monitor: &Monitor,
        range: BlockRange,
        interval: Duration,
        message: Arc<str>,
        retention_height: Option<BlockNumber>,
    ) {
        let attempts = self
            .failures
            .get(&monitor.id)
            .filter(|f| f.generation == monitor.generation && f.range.start() == range.start())
            .map_or(0, |f| f.attempts.saturating_add(1));
        let prefix_end = retention_height
            .filter(|height| range.start() < *height && *height <= range.end())
            .map(|height| height - 1);
        let delay = if prefix_end.is_some() {
            Duration::ZERO
        } else {
            interval.saturating_mul(1 << attempts.min(10)).min(Duration::from_secs(30))
        };
        self.failures.insert(
            monitor.id,
            Failure {
                generation: monitor.generation,
                range,
                prefix_end,
                attempts,
                retry_at: Instant::now() + delay,
                message,
            },
        );
    }

    pub(super) fn pending(
        &self,
        monitors: &[Arc<Monitor>],
        progress: &[Progress],
    ) -> Option<(BlockRange, Arc<str>)> {
        monitors.iter().zip(progress).find_map(|(monitor, position)| {
            let from = Cursor(position.cursor).next(monitor.start_block);
            self.failures
                .get(&monitor.id)
                .filter(|f| {
                    f.prefix_end.is_none()
                        && f.generation == monitor.generation
                        && f.range.start() == from
                })
                .map(|f| (f.range, Arc::clone(&f.message)))
        })
    }
}
