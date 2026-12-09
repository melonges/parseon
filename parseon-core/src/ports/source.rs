use std::sync::Arc;

use async_trait::async_trait;

use crate::{BlockNumber, ChainId, ExecutionOutcome, SourceBlock, SourceLog, TxHash, Url};
use alloy::primitives::{Address, B256};

pub trait BlockSourceFactory: Send + Sync {
    fn connect(&self, rpc_url: &Url) -> anyhow::Result<Arc<dyn BlockSource>>;
}

#[derive(Debug, thiserror::Error)]
#[error("block source request failed")]
pub struct BlockSourceRequestError {
    #[source]
    source: anyhow::Error,
}

impl BlockSourceRequestError {
    #[must_use]
    pub fn new(source: anyhow::Error) -> Self {
        Self { source }
    }
}

#[async_trait]
pub trait BlockSource: Send + Sync {
    async fn chain_id(&self) -> anyhow::Result<u64>;
    async fn finalized_head(&self) -> anyhow::Result<BlockNumber>;
    async fn fetch_block(&self, block_number: BlockNumber) -> anyhow::Result<SourceBlock>;
    async fn fetch_execution_outcomes(
        &self,
        block_number: BlockNumber,
        transaction_hashes: &[TxHash],
    ) -> anyhow::Result<Vec<ExecutionOutcome>>;
    async fn fetch_logs(&self, _query: LogQuery) -> anyhow::Result<Vec<SourceLog>> {
        anyhow::bail!("log fetching is not implemented")
    }
    fn set_rpc_url(&self, _rpc_url: &Url) -> anyhow::Result<()> {
        anyhow::bail!("RPC URL rotation is not supported by this block source")
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BlockRange {
    start: BlockNumber,
    end: BlockNumber,
}

impl BlockRange {
    #[must_use]
    pub const fn new(start: BlockNumber, end: BlockNumber) -> Option<Self> {
        if start <= end { Some(Self { start, end }) } else { None }
    }

    #[must_use]
    pub const fn single(block_number: BlockNumber) -> Self {
        Self { start: block_number, end: block_number }
    }

    #[must_use]
    pub const fn start(self) -> BlockNumber {
        self.start
    }

    #[must_use]
    pub const fn end(self) -> BlockNumber {
        self.end
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct LogTarget {
    address: Address,
    topic0: B256,
}

impl LogTarget {
    #[must_use]
    pub const fn new(address: Address, topic0: B256) -> Self {
        Self { address, topic0 }
    }

    #[must_use]
    pub const fn address(self) -> Address {
        self.address
    }

    #[must_use]
    pub const fn topic0(self) -> B256 {
        self.topic0
    }
}

#[derive(Debug, Clone)]
pub struct LogQuery {
    range: BlockRange,
    targets: Vec<LogTarget>,
}

impl LogQuery {
    #[must_use]
    pub fn new(range: BlockRange, mut targets: Vec<LogTarget>) -> Self {
        targets.sort_unstable();
        targets.dedup();
        Self { range, targets }
    }

    #[must_use]
    pub const fn range(&self) -> BlockRange {
        self.range
    }

    #[must_use]
    pub fn targets(&self) -> &[LogTarget] {
        &self.targets
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.targets.is_empty()
    }

    #[must_use]
    pub fn into_parts(self) -> (BlockRange, Vec<LogTarget>) {
        (self.range, self.targets)
    }
}

pub struct InFlightGuard<'a> {
    telemetry: &'a dyn crate::ports::Telemetry,
    chain_id: ChainId,
    stage: &'static str,
}

impl<'a> InFlightGuard<'a> {
    pub fn new(
        telemetry: &'a dyn crate::ports::Telemetry,
        chain_id: ChainId,
        stage: &'static str,
    ) -> Self {
        telemetry.adjust_in_flight(chain_id, stage, 1);
        Self { telemetry, chain_id, stage }
    }
}

impl Drop for InFlightGuard<'_> {
    fn drop(&mut self) {
        self.telemetry.adjust_in_flight(self.chain_id, self.stage, -1);
    }
}
