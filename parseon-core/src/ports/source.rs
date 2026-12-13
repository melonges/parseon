use std::sync::Arc;

use async_trait::async_trait;
use tokio::sync::OwnedRwLockReadGuard;

use crate::{
    BlockNumber, BlockRef, Chain, ChainAnchor, ChainId, ExecutionOutcome, SourceBlock, SourceLog,
    TxHash, Url,
};
use alloy::primitives::{Address, B256};

pub trait BlockSourceFactory: Send + Sync {
    fn historical_source(
        &self,
        _chain: Chain,
        _target: &crate::Target,
        _start: BlockNumber,
        _head: BlockNumber,
    ) -> &'static str {
        "json-rpc"
    }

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
    fn rpc_endpoint(&self) -> Option<Url> {
        None
    }

    fn historical_dataset(
        &self,
        _chain: Chain,
        _target: &crate::Target,
        _start: u64,
        _head: u64,
    ) -> Option<&'static str> {
        None
    }

    async fn probe_event_history(
        &self,
        block: BlockRef,
        target: LogTarget,
        _dataset: Option<&str>,
    ) -> anyhow::Result<&'static str> {
        self.fetch_logs(LogQuery::at_block(block, vec![target])).await?;
        Ok("json-rpc")
    }

    async fn pin_generation(&self) -> Option<OwnedRwLockReadGuard<u64>> {
        None
    }

    async fn block_ref(&self, chain: Chain, number: BlockNumber) -> anyhow::Result<BlockRef> {
        let block = self.fetch_block(number).await?;
        anyhow::ensure!(block.number == number, "source returned an unexpected block height");
        Ok(block.block_ref(chain))
    }

    async fn finalized_ref(&self, chain: Chain) -> anyhow::Result<BlockRef> {
        self.block_ref(chain, self.finalized_head().await?).await
    }

    async fn chain_id(&self) -> anyhow::Result<u64>;
    async fn finalized_head(&self) -> anyhow::Result<BlockNumber>;
    async fn fetch_block(&self, block_number: BlockNumber) -> anyhow::Result<SourceBlock>;
    async fn historical_transaction_blocks(
        &self,
        _chain: Chain,
        _range: BlockRange,
        _targets: &[&crate::Target],
    ) -> anyhow::Result<Option<std::collections::BTreeSet<BlockNumber>>> {
        Ok(None)
    }
    async fn fetch_complete_receipts(
        &self,
        _reference: BlockRef,
        _block: &SourceBlock,
    ) -> anyhow::Result<Vec<crate::activity::SourceReceipt>> {
        anyhow::bail!("complete receipts unavailable from this source")
    }
    async fn fetch_execution_outcomes(
        &self,
        block: BlockRef,
        transaction_count: usize,
        transaction_hashes: &[TxHash],
    ) -> anyhow::Result<Vec<ExecutionOutcome>>;
    async fn fetch_logs(&self, _query: LogQuery) -> anyhow::Result<Vec<SourceLog>> {
        anyhow::bail!("log fetching is not implemented")
    }
    async fn set_rpc_url(&self, _rpc_url: &Url) -> anyhow::Result<()> {
        anyhow::bail!("RPC URL rotation is not supported by this block source")
    }
}

impl BlockRef {
    pub fn advances(self, previous: Option<Self>) -> anyhow::Result<bool> {
        let Some(previous) = previous else {
            return Ok(true);
        };
        anyhow::ensure!(self.chain == previous.chain, "published chain mismatch");
        if self.number == previous.number {
            previous.check_hash(self.hash)?;
        } else if previous.number.checked_add(1) == Some(self.number) {
            previous.check_hash(self.parent_hash)?;
        }
        Ok(self.number > previous.number)
    }

    pub fn verify_observation(self, observed: Self) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.chain == observed.chain && self.number == observed.number,
            "source returned an unexpected chain or height"
        );
        self.check_hash(observed.hash)?;
        if let Some(number) = self.number.checked_sub(1) {
            Self { number, hash: self.parent_hash, ..self }.check_hash(observed.parent_hash)?;
        } else {
            anyhow::ensure!(
                self.parent_hash == observed.parent_hash,
                "inconsistent genesis header"
            );
        }
        Ok(())
    }

    fn check_hash(self, observed: B256) -> anyhow::Result<()> {
        if self.hash != observed {
            return Err(crate::CheckpointMismatch {
                chain: self.chain,
                number: self.number,
                expected: self.hash,
                observed,
            }
            .into());
        }
        Ok(())
    }

    pub async fn verify(self, source: &dyn BlockSource, head: BlockNumber) -> anyhow::Result<()> {
        anyhow::ensure!(head >= self.number, "endpoint is behind published height {}", self.number);
        self.check_hash(source.block_ref(self.chain, self.number).await?.hash)
    }
}

impl ChainAnchor {
    pub async fn capture(source: &dyn BlockSource, chain: Chain) -> anyhow::Result<Self> {
        let genesis = source.block_ref(chain, 0).await?;
        let checkpoint = source.finalized_ref(chain).await?;
        checkpoint.verify(source, checkpoint.number).await?;
        anyhow::ensure!(
            checkpoint.number != 0 || checkpoint.hash == genesis.hash,
            "genesis disagrees with finalized block zero"
        );
        Ok(Self {
            genesis_hash: genesis.hash,
            checkpoint_number: checkpoint.number,
            checkpoint_hash: checkpoint.hash,
        })
    }

    pub async fn verify(
        &self,
        source: &dyn BlockSource,
        chain: Chain,
        head: BlockNumber,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            head >= self.checkpoint_number,
            "endpoint is behind finalized checkpoint {}",
            self.checkpoint_number
        );
        let genesis = source.block_ref(chain, 0).await?;
        let checkpoint = source.block_ref(chain, self.checkpoint_number).await?;
        if genesis.hash != self.genesis_hash {
            return Err(crate::CheckpointMismatch {
                chain,
                number: 0,
                expected: self.genesis_hash,
                observed: genesis.hash,
            }
            .into());
        }
        if checkpoint.hash != self.checkpoint_hash {
            return Err(crate::CheckpointMismatch {
                chain,
                number: checkpoint.number,
                expected: self.checkpoint_hash,
                observed: checkpoint.hash,
            }
            .into());
        }
        Ok(())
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

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct IndexedTopics(pub [Option<B256>; 3]);

impl IndexedTopics {
    #[must_use]
    pub fn matches(&self, topics: &[B256]) -> bool {
        self.0
            .iter()
            .enumerate()
            .all(|(i, condition)| condition.is_none_or(|value| topics.get(i + 1) == Some(&value)))
    }

    fn widen(&mut self, other: Self) {
        for (ours, theirs) in self.0.iter_mut().zip(other.0) {
            if *ours != theirs {
                *ours = None;
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct LogTarget {
    pub indexed: IndexedTopics,
    address: Address,
    topic0: B256,
}

impl LogTarget {
    #[must_use]
    pub const fn new(address: Address, topic0: B256) -> Self {
        Self { address, topic0, indexed: IndexedTopics([None; 3]) }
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
    block: Option<BlockRef>,
    range: BlockRange,
    targets: Vec<LogTarget>,
}

impl LogQuery {
    #[must_use]
    pub fn new(range: BlockRange, targets: Vec<LogTarget>) -> Self {
        let mut pairs = std::collections::BTreeMap::<_, LogTarget>::new();
        for target in targets {
            pairs
                .entry((target.address, target.topic0))
                .and_modify(|previous| previous.indexed.widen(target.indexed))
                .or_insert(target);
        }
        Self { block: None, range, targets: pairs.into_values().collect() }
    }

    #[must_use]
    pub fn at_block(block: BlockRef, targets: Vec<LogTarget>) -> Self {
        Self { block: Some(block), ..Self::new(BlockRange::single(block.number), targets) }
    }

    #[must_use]
    pub const fn block(&self) -> Option<BlockRef> {
        self.block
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

pub struct HistoricalLogPage {
    pub source: &'static str,
    pub first: BlockRef,
    pub last: BlockRef,
    pub logs: Vec<SourceLog>,
}

#[async_trait]
pub trait HistoricalLogSource: Send + Sync {
    fn dataset(&self, chain: Chain) -> Option<&'static str>;
    async fn read_page(&self, chain: Chain, query: &LogQuery) -> anyhow::Result<HistoricalLogPage>;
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

#[cfg(test)]
mod topic_tests {
    use super::{BlockRange, IndexedTopics, LogQuery, LogTarget};
    use crate::{Address, B256};

    #[test]
    fn union_preserves_every_monitor_and_common_positions() {
        let wide = LogTarget::new(Address::ZERO, B256::ZERO);
        let mut first = wide;
        first.indexed =
            IndexedTopics([Some(B256::repeat_byte(1)), Some(B256::repeat_byte(3)), None]);
        let mut second = first;
        second.indexed.0[0] = Some(B256::repeat_byte(2));
        let shared = LogQuery::new(BlockRange::single(1), vec![first, second]);
        assert_eq!(shared.targets()[0].indexed.0, [None, Some(B256::repeat_byte(3)), None]);
        assert_eq!(LogQuery::new(BlockRange::single(1), vec![first, wide]).targets(), &[wide]);
        assert!(!first.indexed.matches(&[B256::ZERO]));
    }
}
