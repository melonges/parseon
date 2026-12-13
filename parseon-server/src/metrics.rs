use std::sync::Arc;
use std::time::Duration;

use prometheus_client::encoding::{EncodeLabelSet, text};
use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::family::Family;
use prometheus_client::metrics::gauge::Gauge;
use prometheus_client::metrics::histogram::{Histogram, exponential_buckets};
use prometheus_client::registry::Registry;

use parseon_core::ports::Telemetry;
use parseon_core::status::{RuntimeStatus, WorkerState};

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct ChainLabels {
    chain_id: String,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct BackfillLabels {
    chain_id: String,
    target: &'static str,
    source: &'static str,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct ResultLabels {
    chain_id: String,
    kind: &'static str,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct OutcomeLabels {
    chain_id: String,
    outcome: &'static str,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct StageLabels {
    chain_id: String,
    stage: &'static str,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct CacheLabels {
    chain_id: String,
    result: &'static str,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct RpcLabels {
    chain_id: String,
    operation: &'static str,
    outcome: &'static str,
    strategy: &'static str,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct RpcDurationLabels {
    chain_id: String,
    operation: &'static str,
    strategy: &'static str,
}

struct Inner {
    backfill_ranges: Family<BackfillLabels, Counter>,
    rpc_http_requests: Family<ChainLabels, Counter>,
    rpc_provider_credits: Family<ChainLabels, Counter>,
    rpc_credit_reports: Family<ChainLabels, Counter>,
    rpc_elements: Family<ChainLabels, Counter>,
    rpc_request_bytes: Family<ChainLabels, Counter>,
    rpc_response_bytes: Family<ChainLabels, Counter>,
    rpc_wait: Family<StageLabels, Histogram>,
    registry: Registry,
    rpc_operations: Family<RpcLabels, Counter>,
    rpc_duration: Family<RpcDurationLabels, Histogram>,
    blocks_committed: Family<ChainLabels, Counter>,
    results_committed: Family<ResultLabels, Counter>,
    storage_commit_duration: Family<OutcomeLabels, Histogram>,
    worker_lag: Family<ChainLabels, Gauge>,
    in_flight: Family<StageLabels, Gauge>,
    monitor_indexes: Family<CacheLabels, Counter>,
    cache_access: Family<CacheLabels, Counter>,
}

fn histogram() -> Histogram {
    Histogram::new(exponential_buckets(0.001, 2.0, 16))
}

#[derive(Clone)]
pub(crate) struct Metrics {
    inner: Arc<Inner>,
}

fn counter<
    L: Clone + std::hash::Hash + Eq + EncodeLabelSet + std::fmt::Debug + Send + Sync + 'static,
>(
    registry: &mut Registry,
    name: &'static str,
    help: &'static str,
) -> Family<L, Counter> {
    let metric = Family::default();
    registry.register(name, help, metric.clone());
    metric
}

fn worker_gauges(
    registry: &mut Registry,
) -> (Family<ChainLabels, Gauge>, Family<StageLabels, Gauge>) {
    let worker_lag = Family::default();
    let in_flight = Family::default();

    registry.register(
        "parseon_worker_lag_blocks",
        "Finalized blocks between the slowest active monitor and the finalized head.",
        worker_lag.clone(),
    );
    registry.register(
        "parseon_in_flight",
        "Work currently in flight by bounded pipeline stage.",
        in_flight.clone(),
    );
    (worker_lag, in_flight)
}

impl Default for Metrics {
    fn default() -> Self {
        let rpc_wait = Family::new_with_constructor(histogram as fn() -> Histogram);
        let rpc_duration = Family::new_with_constructor(histogram as fn() -> Histogram);
        let storage_commit_duration = Family::new_with_constructor(histogram as fn() -> Histogram);
        let mut registry = Registry::default();
        let backfill_ranges = counter(
            &mut registry,
            "parseon_backfill_ranges",
            "Historical range reads by selected block source.",
        );
        let rpc_http_requests = counter(
            &mut registry,
            "parseon_rpc_http_requests",
            "Physical JSON-RPC HTTP requests sent.",
        );
        let rpc_provider_credits = counter(
            &mut registry,
            "parseon_rpc_provider_credits",
            "Whole credits from configured per-response provider charges.",
        );
        let rpc_credit_reports = counter(
            &mut registry,
            "parseon_rpc_credit_reports",
            "RPC HTTP responses with a valid configured per-response charge.",
        );
        let rpc_elements = counter(
            &mut registry,
            "parseon_rpc_elements",
            "JSON-RPC calls including individual batch elements.",
        );
        let rpc_request_bytes =
            counter(&mut registry, "parseon_rpc_request_bytes", "JSON-RPC request payload bytes.");
        let rpc_response_bytes = counter(
            &mut registry,
            "parseon_rpc_response_bytes",
            "JSON-RPC response payload bytes.",
        );
        registry.register(
            "parseon_rpc_wait_seconds",
            "Seconds waiting for RPC permits or provider backoff.",
            rpc_wait.clone(),
        );
        let rpc_operations =
            counter(&mut registry, "parseon_rpc_operations", "Logical block source operations.");
        registry.register(
            "parseon_rpc_operation_duration_seconds",
            "Block source operation duration in seconds.",
            rpc_duration.clone(),
        );
        let blocks_committed = counter(
            &mut registry,
            "parseon_blocks_committed",
            "Blocks committed atomically with monitor cursor progress.",
        );
        let results_committed = counter(
            &mut registry,
            "parseon_results_committed",
            "Decoded results committed to storage.",
        );
        registry.register(
            "parseon_storage_commit_duration_seconds",
            "Atomic block commit duration in seconds.",
            storage_commit_duration.clone(),
        );
        let (worker_lag, in_flight) = worker_gauges(&mut registry);
        let cache_access =
            counter(&mut registry, "parseon_block_cache_access", "Block cache accesses by result.");

        let monitor_indexes = counter(
            &mut registry,
            "parseon_monitor_index",
            "Polls that reuse or rebuild the compiled monitor index.",
        );
        Self {
            inner: Arc::new(Inner {
                backfill_ranges,
                rpc_http_requests,
                rpc_provider_credits,
                rpc_credit_reports,
                rpc_elements,
                rpc_request_bytes,
                rpc_response_bytes,
                rpc_wait,
                registry,
                rpc_operations,
                rpc_duration,
                blocks_committed,
                results_committed,
                storage_commit_duration,
                worker_lag,
                in_flight,
                monitor_indexes,
                cache_access,
            }),
        }
    }
}

impl Metrics {
    fn chain_labels(chain_id: u64) -> ChainLabels {
        ChainLabels { chain_id: chain_id.to_string() }
    }
}

pub(crate) fn render_health(
    mut output: String,
    status: &RuntimeStatus,
    oldest_delivery: Option<i64>,
) -> anyhow::Result<String> {
    let mut registry = Registry::default();
    let suspended = Family::<ChainLabels, Gauge>::default();
    let blocked = Family::<ChainLabels, Gauge>::default();
    for chain in status.snapshot() {
        let labels = Metrics::chain_labels(chain.chain_id);
        suspended
            .get_or_create(&labels)
            .set(i64::from(chain.worker_state == WorkerState::Suspended));
        let lanes = if chain.enabled { chain.blocked_ranges.iter().flatten().count() } else { 0 };
        blocked.get_or_create(&labels).set(i64::try_from(lanes)?);
    }
    registry.register(
        "parseon_chain_suspended",
        "Chain suspended on a finalized hash conflict.",
        suspended,
    );
    registry.register(
        "parseon_worker_blocked_lanes",
        "Indexing lanes waiting on an uncommitted interval.",
        blocked,
    );
    if let Some(timestamp) = oldest_delivery {
        let pending: Gauge = Gauge::default();
        pending.set(timestamp);
        registry.register(
            "parseon_webhook_oldest_pending_timestamp_seconds",
            "Unix time of the oldest queued webhook. Zero when the queue is empty.",
            pending,
        );
    }
    if let Some(prefix) = output.strip_suffix("# EOF\n") {
        output.truncate(prefix.len());
    }
    text::encode_registry(&mut output, &registry)?;
    text::encode_eof(&mut output)?;
    Ok(output)
}

impl Telemetry for Metrics {
    fn record_backfill(&self, chain: u64, target: &'static str, source: &'static str) {
        self.inner
            .backfill_ranges
            .get_or_create(&BackfillLabels { chain_id: chain.to_string(), target, source })
            .inc();
    }

    fn rpc_credits(&self, chain: u64, units: u64, reported_responses: u64) {
        let labels = Self::chain_labels(chain);
        self.inner.rpc_provider_credits.get_or_create(&labels).inc_by(units);
        self.inner.rpc_credit_reports.get_or_create(&labels).inc_by(reported_responses);
    }

    fn rpc_sent(&self, chain: u64, elements: usize, bytes: usize) {
        let labels = Self::chain_labels(chain);
        self.inner.rpc_http_requests.get_or_create(&labels).inc();
        self.inner.rpc_elements.get_or_create(&labels).inc_by(elements as u64);
        self.inner.rpc_request_bytes.get_or_create(&labels).inc_by(bytes as u64);
    }
    fn rpc_received(&self, chain: u64, bytes: usize) {
        self.inner
            .rpc_response_bytes
            .get_or_create(&Self::chain_labels(chain))
            .inc_by(bytes as u64);
    }
    fn rpc_wait(&self, chain: u64, stage: &'static str, elapsed: Duration) {
        self.inner
            .rpc_wait
            .get_or_create(&StageLabels { chain_id: chain.to_string(), stage })
            .observe(elapsed.as_secs_f64());
    }

    fn record_rpc(
        &self,
        chain_id: u64,
        operation: &'static str,
        strategy: &'static str,
        outcome: &'static str,
        elapsed: Duration,
    ) {
        self.inner
            .rpc_operations
            .get_or_create(&RpcLabels {
                chain_id: chain_id.to_string(),
                operation,
                outcome,
                strategy,
            })
            .inc();
        self.inner
            .rpc_duration
            .get_or_create(&RpcDurationLabels {
                chain_id: chain_id.to_string(),
                operation,
                strategy,
            })
            .observe(elapsed.as_secs_f64());
    }

    fn record_monitor_index(&self, chain: u64, reused: bool) {
        self.inner
            .monitor_indexes
            .get_or_create(&CacheLabels {
                chain_id: chain.to_string(),
                result: if reused { "reused" } else { "rebuilt" },
            })
            .inc();
    }

    fn record_cache(&self, chain_id: u64, hit: bool) {
        self.inner
            .cache_access
            .get_or_create(&CacheLabels {
                chain_id: chain_id.to_string(),
                result: if hit { "hit" } else { "miss" },
            })
            .inc();
    }

    fn record_commit(
        &self,
        chain_id: u64,
        heights: u64,
        results: parseon_core::ports::telemetry::ResultCounts,
        outcome: &'static str,
        elapsed: Duration,
    ) {
        self.inner
            .storage_commit_duration
            .get_or_create(&OutcomeLabels { chain_id: chain_id.to_string(), outcome })
            .observe(elapsed.as_secs_f64());
        if outcome != "success" {
            return;
        }
        self.inner.blocks_committed.get_or_create(&Self::chain_labels(chain_id)).inc_by(heights);
        for (kind, count) in [
            ("call", results.calls),
            ("event", results.events),
            ("address_activity", results.address_activity),
        ] {
            if count > 0 {
                self.inner
                    .results_committed
                    .get_or_create(&ResultLabels { chain_id: chain_id.to_string(), kind })
                    .inc_by(count);
            }
        }
    }

    fn set_worker_lag(&self, chain_id: u64, lag: u64) {
        self.inner
            .worker_lag
            .get_or_create(&Self::chain_labels(chain_id))
            .set(i64::try_from(lag).unwrap_or(i64::MAX));
    }

    fn adjust_in_flight(&self, chain_id: u64, stage: &'static str, delta: i64) {
        let gauge = self
            .inner
            .in_flight
            .get_or_create(&StageLabels { chain_id: chain_id.to_string(), stage });
        if delta > 0 {
            gauge.inc_by(delta);
        } else {
            gauge.dec_by(-delta);
        }
    }

    fn render(&self) -> anyhow::Result<String> {
        let mut output = String::new();
        text::encode(&mut output, &self.inner.registry)?;
        Ok(output)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_bounded_labels_without_rpc_urls() {
        let metrics = Metrics::default();
        metrics.record_backfill(8453, "transactions", "etherscan-v2+rpc");
        metrics.record_rpc(8453, "receipts", "batch", "success", Duration::from_millis(2));
        metrics.rpc_sent(8453, 5, 216);
        assert!(!metrics.render().unwrap().contains("parseon_rpc_provider_credits_total{"));
        metrics.rpc_credits(8453, 12, 2);
        metrics.rpc_received(8453, 1000);
        metrics.rpc_wait(8453, "backoff", Duration::from_secs(2));
        metrics.record_cache(8453, true);
        metrics.record_commit(
            8453,
            10,
            parseon_core::ports::telemetry::ResultCounts {
                calls: 2,
                events: 1,
                address_activity: 1,
            },
            "success",
            Duration::from_millis(1),
        );
        metrics.set_worker_lag(8453, 7);
        metrics.adjust_in_flight(8453, "storage", 1);

        let output = metrics.render().unwrap();
        assert!(output.contains(
            r#"parseon_backfill_ranges_total{chain_id="8453",target="transactions",source="etherscan-v2+rpc"} 1"#
        ));
        assert!(output.contains("parseon_rpc_provider_credits_total{chain_id=\"8453\"} 12"));
        assert!(output.contains("parseon_rpc_credit_reports_total{chain_id=\"8453\"} 2"));
        assert!(output.contains("parseon_rpc_operations_total"));
        assert!(output.contains("parseon_rpc_elements_total{chain_id=\"8453\"} 5"));
        assert!(output.contains("parseon_rpc_http_requests_total{chain_id=\"8453\"} 1"));
        assert!(output.contains("chain_id=\"8453\""));
        assert!(output.contains("strategy=\"batch\""));
        assert!(output.contains("parseon_storage_commit_duration_seconds"));
        assert!(output.contains("stage=\"storage\""));
        assert!(!output.contains("rpc_url"));
    }
}
