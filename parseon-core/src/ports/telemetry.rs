use std::time::Duration;

use crate::{BlockNumber, ChainId};

#[derive(Default, Clone, Copy)]
pub struct ResultCounts {
    pub calls: u64,
    pub events: u64,
    pub address_activity: u64,
}

pub trait Telemetry: Send + Sync {
    fn record_backfill(&self, _chain: ChainId, _target: &'static str, _source: &'static str) {}
    fn rpc_credits(&self, _chain: ChainId, _units: u64, _reported_responses: u64) {}
    fn rpc_sent(&self, _chain: ChainId, _elements: usize, _json_bytes: usize) {}
    fn rpc_received(&self, _chain: ChainId, _json_bytes: usize) {}
    fn rpc_wait(&self, _chain: ChainId, _reason: &'static str, _elapsed: Duration) {}

    fn record_monitor_index(&self, _chain: ChainId, _reused: bool) {}

    fn record_rpc(
        &self,
        chain_id: ChainId,
        operation: &'static str,
        strategy: &'static str,
        outcome: &'static str,
        elapsed: Duration,
    );
    fn record_cache(&self, chain_id: ChainId, hit: bool);
    fn record_commit(
        &self,
        chain_id: ChainId,
        heights: u64,
        results: ResultCounts,
        outcome: &'static str,
        elapsed: Duration,
    );
    fn set_worker_lag(&self, chain_id: ChainId, lag: BlockNumber);
    fn adjust_in_flight(&self, chain_id: ChainId, stage: &'static str, delta: i64);
    fn render(&self) -> anyhow::Result<String>;
}

#[derive(Default)]
pub struct NoopTelemetry;

impl Telemetry for NoopTelemetry {
    fn record_rpc(
        &self,
        _: ChainId,
        _: &'static str,
        _: &'static str,
        _: &'static str,
        _: Duration,
    ) {
    }
    fn record_cache(&self, _: ChainId, _: bool) {}
    fn record_commit(&self, _: ChainId, _: u64, _: ResultCounts, _: &'static str, _: Duration) {}
    fn set_worker_lag(&self, _: ChainId, _: BlockNumber) {}
    fn adjust_in_flight(&self, _: ChainId, _: &'static str, _: i64) {}
    fn render(&self) -> anyhow::Result<String> {
        Ok(String::new())
    }
}
