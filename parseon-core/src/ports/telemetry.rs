use std::time::Duration;

use crate::{BlockNumber, ChainId};

pub trait Telemetry: Send + Sync {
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
        calls: u64,
        events: u64,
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
    fn record_commit(&self, _: ChainId, _: u64, _: u64, _: &'static str, _: Duration) {}
    fn set_worker_lag(&self, _: ChainId, _: BlockNumber) {}
    fn adjust_in_flight(&self, _: ChainId, _: &'static str, _: i64) {}
    fn render(&self) -> anyhow::Result<String> {
        Ok(String::new())
    }
}
