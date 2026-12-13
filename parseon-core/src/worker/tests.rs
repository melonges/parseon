use std::collections::HashMap;
use std::num::{NonZeroU64, NonZeroUsize};
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use alloy::primitives::{Address, B256};
use async_trait::async_trait;
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;

use super::{
    BlockNumber, Chain, PollContext, PollOutcome, PollResult, SourceStatus, WorkerConfig,
    probe_source, run_once,
};
use crate::filter::Filter;
use crate::monitor::Monitor;
use crate::ports::{
    BlockCache, BlockCommit, BlockRange, BlockSource, IndexStorage, LogQuery, NoopSink,
    NoopTelemetry, Sink,
};
use crate::status::ChainStatus;
use crate::{
    BlockTransaction, CallTarget, Cursor, EventTarget, ExecutionOutcome, MonitorId, SourceBlock,
    Target,
};

struct CommitGate {
    started: tokio::sync::Notify,
    release: Semaphore,
}

struct FakeStorage {
    gate: Option<CommitGate>,
    monitor: Monitor,
    commits: Mutex<Vec<BlockCommit>>,
}

struct MultiMonitorStorage {
    retained: Option<(MonitorId, u64)>,
    monitors: Vec<Monitor>,
    commits: Mutex<Vec<BlockCommit>>,
}

struct RejectingStorage(Monitor);

#[derive(Default)]
struct RecordingSink(std::sync::atomic::AtomicUsize);

impl Sink for RecordingSink {
    fn notify(&self) {
        self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
}

fn completed(outcome: PollOutcome) -> PollResult {
    let PollOutcome::Completed(poll) = outcome else { panic!("poll unexpectedly cancelled") };
    poll
}

#[async_trait]
impl IndexStorage for FakeStorage {
    async fn acquire_writer(
        &self,
        _: Chain,
        _: &str,
        _: Option<&crate::Url>,
    ) -> anyhow::Result<Option<i64>> {
        Ok(Some(1))
    }

    async fn release_writer(&self, _: Chain, _: &str) -> anyhow::Result<()> {
        Ok(())
    }

    async fn load_monitors(&self, chain: Chain) -> anyhow::Result<Vec<Monitor>> {
        Ok((self.monitor.chain == chain).then(|| self.monitor.clone()).into_iter().collect())
    }

    async fn commit_block(&self, commit: &BlockCommit) -> anyhow::Result<()> {
        let _release = if let Some(gate) = &self.gate {
            gate.started.notify_one();
            Some(gate.release.acquire().await?)
        } else {
            None
        };
        self.commits.lock().unwrap().push(commit.clone());
        Ok(())
    }
}

#[async_trait]
impl IndexStorage for MultiMonitorStorage {
    async fn acquire_writer(
        &self,
        _: Chain,
        _: &str,
        _: Option<&crate::Url>,
    ) -> anyhow::Result<Option<i64>> {
        Ok(Some(1))
    }

    async fn release_writer(&self, _: Chain, _: &str) -> anyhow::Result<()> {
        Ok(())
    }

    async fn load_monitors(&self, chain: Chain) -> anyhow::Result<Vec<Monitor>> {
        let commits = self.commits.lock().unwrap();
        Ok(self
            .monitors
            .iter()
            .filter(|monitor| monitor.chain == chain)
            .cloned()
            .map(|mut monitor| {
                if let Some(last) = commits
                    .iter()
                    .rev()
                    .find(|commit| commit.monitors.iter().any(|member| member.id == monitor.id))
                {
                    monitor.cursor = Cursor(Some(last.boundary.number));
                    monitor.cursor_hash = Some(last.boundary.hash);
                    monitor.completed = monitor.end_block == monitor.cursor.0;
                }
                monitor
            })
            .collect())
    }

    async fn commit_block(&self, commit: &BlockCommit) -> anyhow::Result<()> {
        if let Some((id, capacity)) = self.retained
            && commit.monitors.iter().any(|monitor| monitor.id == id)
            && let Some(block_number) = commit.from_block.checked_add(capacity)
            && block_number <= commit.boundary.number
        {
            return Err(
                crate::ports::sink::RetentionExceeded { monitor_id: id, block_number }.into()
            );
        }
        self.commits.lock().unwrap().push(commit.clone());
        Ok(())
    }
}

#[async_trait]
impl IndexStorage for RejectingStorage {
    async fn acquire_writer(
        &self,
        _: Chain,
        _: &str,
        _: Option<&crate::Url>,
    ) -> anyhow::Result<Option<i64>> {
        Ok(Some(1))
    }

    async fn release_writer(&self, _: Chain, _: &str) -> anyhow::Result<()> {
        Ok(())
    }

    async fn load_monitors(&self, chain: Chain) -> anyhow::Result<Vec<Monitor>> {
        Ok((self.0.chain == chain).then(|| self.0.clone()).into_iter().collect())
    }

    async fn commit_block(&self, _: &BlockCommit) -> anyhow::Result<()> {
        anyhow::bail!("storage commit failed")
    }
}

struct FakeSource;

#[derive(Default)]
struct CandidateSource {
    candidates: Mutex<Vec<B256>>,
}

struct UnsupportedFinalizedSource;

struct PendingSource;

#[derive(Default)]
struct MixedReceiptSource {
    missing: AtomicBool,
    conflicting_log: bool,
}

impl MixedReceiptSource {
    fn hash(height: BlockNumber) -> B256 {
        B256::repeat_byte(u8::try_from(height).unwrap())
    }

    fn log(height: BlockNumber) -> crate::SourceLog {
        crate::SourceLog {
            block_number: Some(height),
            block_hash: Self::hash(height),
            transaction_hash: Some(Self::hash(height)),
            transaction_index: 0,
            log_index: Some(0),
            address: Address::repeat_byte(1),
            topics: vec![B256::repeat_byte(2)],
            data: Vec::new().into(),
            removed: false,
        }
    }
}

#[async_trait]
impl BlockSource for MixedReceiptSource {
    async fn chain_id(&self) -> anyhow::Result<u64> {
        Ok(1)
    }

    async fn finalized_head(&self) -> anyhow::Result<BlockNumber> {
        Ok(12)
    }

    async fn block_ref(
        &self,
        chain: Chain,
        number: BlockNumber,
    ) -> anyhow::Result<crate::BlockRef> {
        Ok(crate::BlockRef {
            chain,
            number,
            hash: Self::hash(number),
            parent_hash: Self::hash(number - 1),
        })
    }

    async fn fetch_block(&self, number: BlockNumber) -> anyhow::Result<SourceBlock> {
        Ok(SourceBlock {
            number,
            timestamp: number,
            hash: Self::hash(number),
            parent_hash: Self::hash(number - 1),
            transaction_count: 1,
            transactions: vec![BlockTransaction {
                transaction_index: 0,
                hash: Self::hash(number),
                from: Address::ZERO,
                to: Some(Address::repeat_byte(1)),
                input: Vec::new().into(),
                value: alloy::primitives::U256::ZERO,
            }],
        })
    }

    async fn fetch_complete_receipts(
        &self,
        reference: crate::BlockRef,
        _: &SourceBlock,
    ) -> anyhow::Result<Vec<crate::activity::SourceReceipt>> {
        anyhow::ensure!(
            reference.number != 11 || !self.missing.load(Ordering::Relaxed),
            "receipt missing at block 11"
        );
        Ok(vec![crate::activity::SourceReceipt {
            outcome: ExecutionOutcome {
                succeeded: true,
                transaction_index: 0,
                transaction_hash: Self::hash(reference.number),
            },
            contract_address: None,
            logs: vec![Self::log(reference.number)],
        }])
    }

    async fn fetch_execution_outcomes(
        &self,
        _: crate::BlockRef,
        _: usize,
        _: &[B256],
    ) -> anyhow::Result<Vec<ExecutionOutcome>> {
        unreachable!()
    }

    async fn fetch_logs(&self, query: LogQuery) -> anyhow::Result<Vec<crate::SourceLog>> {
        Ok((query.range().start()..=query.range().end())
            .map(|height| {
                let mut log = Self::log(height);
                if height == 11 && self.conflicting_log {
                    log.block_hash = B256::ZERO;
                }
                log
            })
            .collect())
    }
}

#[derive(Default)]
struct RecordingLogSource {
    hash_after_query: Option<B256>,
    logs: Vec<crate::SourceLog>,
    headers: AtomicUsize,
    ranges: Mutex<Vec<BlockRange>>,
    targets: Mutex<Vec<Vec<crate::ports::LogTarget>>>,
}

struct ParallelSource {
    candidate: Option<u64>,
    head: BlockNumber,
    reads: AtomicUsize,
    current: AtomicUsize,
    maximum: AtomicUsize,
    fail_at: Option<BlockNumber>,
}

impl ParallelSource {
    fn new(fail_at: Option<BlockNumber>) -> Self {
        Self {
            candidate: None,
            head: 12,
            reads: AtomicUsize::new(0),
            current: AtomicUsize::new(0),
            maximum: AtomicUsize::new(0),
            fail_at,
        }
    }
}

#[derive(Default)]
struct FakeCache {
    blocks: Mutex<HashMap<(u64, BlockNumber), Arc<SourceBlock>>>,
}

impl BlockCache for FakeCache {
    fn get(&self, block: crate::BlockRef) -> Option<Arc<SourceBlock>> {
        self.blocks
            .lock()
            .unwrap()
            .get(&(block.chain.id, block.number))
            .filter(|entry| entry.block_ref(block.chain) == block)
            .cloned()
    }

    fn put(&self, chain: Chain, block: Arc<SourceBlock>) {
        self.blocks.lock().unwrap().insert((chain.id, block.number), block);
    }

    fn evict_before(&self, chain: Chain, block_number: BlockNumber) {
        self.blocks
            .lock()
            .unwrap()
            .retain(|(chain_id, number), _| *chain_id != chain.id || *number >= block_number);
    }
}

#[async_trait]
impl BlockSource for FakeSource {
    async fn chain_id(&self) -> anyhow::Result<u64> {
        Ok(1)
    }

    async fn finalized_head(&self) -> anyhow::Result<BlockNumber> {
        Ok(10)
    }

    async fn fetch_block(&self, block_number: BlockNumber) -> anyhow::Result<SourceBlock> {
        Ok(SourceBlock {
            transaction_count: 0,
            timestamp: block_number,
            hash: B256::ZERO,
            parent_hash: B256::ZERO,
            number: block_number,
            transactions: Vec::new(),
        })
    }

    async fn fetch_execution_outcomes(
        &self,
        _block: crate::BlockRef,
        _transaction_count: usize,
        _transaction_hashes: &[B256],
    ) -> anyhow::Result<Vec<ExecutionOutcome>> {
        Ok(Vec::new())
    }
}

#[async_trait]
impl BlockSource for CandidateSource {
    async fn chain_id(&self) -> anyhow::Result<u64> {
        Ok(1)
    }

    async fn finalized_head(&self) -> anyhow::Result<BlockNumber> {
        Ok(10)
    }

    async fn fetch_block(&self, block_number: BlockNumber) -> anyhow::Result<SourceBlock> {
        Ok(SourceBlock {
            transaction_count: 4,
            timestamp: block_number,
            hash: B256::ZERO,
            parent_hash: B256::ZERO,
            number: block_number,
            transactions: vec![
                BlockTransaction {
                    transaction_index: 0,
                    hash: B256::repeat_byte(1),
                    from: Address::ZERO,
                    to: Some(Address::ZERO),
                    value: alloy::primitives::U256::ZERO,
                    input: vec![1, 2, 3, 4].into(),
                },
                BlockTransaction {
                    transaction_index: 1,
                    hash: B256::repeat_byte(2),
                    from: Address::ZERO,
                    to: Some(Address::ZERO),
                    value: alloy::primitives::U256::ZERO,
                    input: vec![4, 3, 2, 1].into(),
                },
                BlockTransaction {
                    transaction_index: 2,
                    hash: B256::repeat_byte(3),
                    from: Address::ZERO,
                    to: Some(Address::repeat_byte(1)),
                    value: alloy::primitives::U256::ZERO,
                    input: vec![1, 2, 3, 4].into(),
                },
                BlockTransaction {
                    transaction_index: 3,
                    hash: B256::repeat_byte(4),
                    from: Address::ZERO,
                    to: Some(Address::ZERO),
                    value: alloy::primitives::U256::ZERO,
                    input: vec![1, 2, 3].into(),
                },
            ],
        })
    }

    async fn fetch_execution_outcomes(
        &self,
        _block: crate::BlockRef,
        _transaction_count: usize,
        transaction_hashes: &[B256],
    ) -> anyhow::Result<Vec<ExecutionOutcome>> {
        self.candidates.lock().unwrap().extend_from_slice(transaction_hashes);
        Ok(transaction_hashes
            .iter()
            .copied()
            .map(|transaction_hash| ExecutionOutcome {
                transaction_index: u64::from(transaction_hash[0]) - 1,
                transaction_hash,
                succeeded: true,
            })
            .collect())
    }
}

#[async_trait]
impl BlockSource for UnsupportedFinalizedSource {
    async fn chain_id(&self) -> anyhow::Result<u64> {
        Ok(1)
    }

    async fn finalized_head(&self) -> anyhow::Result<BlockNumber> {
        anyhow::bail!("invalid argument: finalized")
    }

    async fn fetch_block(&self, _block_number: BlockNumber) -> anyhow::Result<SourceBlock> {
        unreachable!()
    }

    async fn fetch_execution_outcomes(
        &self,
        _block: crate::BlockRef,
        _transaction_count: usize,
        _transaction_hashes: &[B256],
    ) -> anyhow::Result<Vec<ExecutionOutcome>> {
        unreachable!()
    }
}

#[async_trait]
impl BlockSource for PendingSource {
    async fn chain_id(&self) -> anyhow::Result<u64> {
        Ok(1)
    }

    async fn finalized_head(&self) -> anyhow::Result<BlockNumber> {
        std::future::pending().await
    }

    async fn fetch_block(&self, _block_number: BlockNumber) -> anyhow::Result<SourceBlock> {
        unreachable!()
    }

    async fn fetch_execution_outcomes(
        &self,
        _block: crate::BlockRef,
        _transaction_count: usize,
        _transaction_hashes: &[B256],
    ) -> anyhow::Result<Vec<ExecutionOutcome>> {
        unreachable!()
    }
}

#[async_trait]
impl BlockSource for RecordingLogSource {
    async fn block_ref(
        &self,
        chain: Chain,
        number: BlockNumber,
    ) -> anyhow::Result<crate::BlockRef> {
        self.headers.fetch_add(1, Ordering::SeqCst);
        let hash = if self.ranges.lock().unwrap().is_empty() {
            B256::ZERO
        } else {
            self.hash_after_query.unwrap_or(B256::ZERO)
        };
        Ok(crate::BlockRef { chain, number, hash, parent_hash: B256::ZERO })
    }

    async fn chain_id(&self) -> anyhow::Result<u64> {
        Ok(1)
    }

    async fn finalized_head(&self) -> anyhow::Result<BlockNumber> {
        Ok(12)
    }

    async fn fetch_block(&self, _block_number: BlockNumber) -> anyhow::Result<SourceBlock> {
        unreachable!()
    }

    async fn fetch_execution_outcomes(
        &self,
        _block: crate::BlockRef,
        _transaction_count: usize,
        _transaction_hashes: &[B256],
    ) -> anyhow::Result<Vec<ExecutionOutcome>> {
        unreachable!()
    }

    async fn fetch_logs(&self, query: LogQuery) -> anyhow::Result<Vec<crate::SourceLog>> {
        self.ranges.lock().unwrap().push(query.range());
        self.targets.lock().unwrap().push(query.targets().to_vec());
        Ok(self.logs.clone())
    }
}

#[async_trait]
impl BlockSource for ParallelSource {
    async fn historical_transaction_blocks(
        &self,
        _: Chain,
        _: BlockRange,
        _: &[&Target],
    ) -> anyhow::Result<Option<std::collections::BTreeSet<u64>>> {
        Ok(self.candidate.map(|height| [height].into()))
    }

    async fn chain_id(&self) -> anyhow::Result<u64> {
        Ok(1)
    }

    async fn finalized_head(&self) -> anyhow::Result<BlockNumber> {
        Ok(self.head)
    }

    async fn block_ref(
        &self,
        chain: Chain,
        number: BlockNumber,
    ) -> anyhow::Result<crate::BlockRef> {
        Ok(crate::BlockRef { chain, number, hash: B256::ZERO, parent_hash: B256::ZERO })
    }

    async fn fetch_block(&self, block_number: BlockNumber) -> anyhow::Result<SourceBlock> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        let in_flight = self.current.fetch_add(1, Ordering::SeqCst) + 1;
        self.maximum.fetch_max(in_flight, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(13_u64.saturating_sub(block_number) * 5)).await;
        self.current.fetch_sub(1, Ordering::SeqCst);
        if self.fail_at == Some(block_number) {
            anyhow::bail!("block {block_number} failed")
        }
        Ok(SourceBlock {
            transaction_count: 0,
            timestamp: block_number,
            hash: B256::ZERO,
            parent_hash: B256::ZERO,
            number: block_number,
            transactions: Vec::new(),
        })
    }

    async fn fetch_execution_outcomes(
        &self,
        _block: crate::BlockRef,
        _transaction_count: usize,
        _transaction_hashes: &[B256],
    ) -> anyhow::Result<Vec<ExecutionOutcome>> {
        Ok(Vec::new())
    }
}

#[tokio::test]
async fn startup_probe_requires_finalized_tag_support() {
    assert_eq!(
        probe_source(&FakeSource).await.unwrap(),
        SourceStatus { chain_id: 1, finalized_head: 10 }
    );

    let error = probe_source(&UnsupportedFinalizedSource).await.unwrap_err();
    assert!(error.to_string().contains("does not support the required finalized block tag"));
}

#[tokio::test]
async fn cancellation_interrupts_initial_source_io() {
    let storage = FakeStorage {
        gate: None,
        monitor: Monitor {
            activation: crate::monitor::Activation::default(),
            delivery: crate::monitor::DeliveryRoute::Original,
            id: MonitorId::new(7).unwrap(),
            chain: Chain::new(1),
            target: Target::Call(CallTarget {
                address: Address::ZERO,
                selector: [1, 2, 3, 4].into(),
                inputs: Vec::new(),
            })
            .into(),
            start_block: 10,
            end_block: None,
            decode_policy: crate::monitor::DecodePolicy::Strict,
            generation: 0,
            cursor_hash: None,
            cursor: Cursor(None),
            completed: false,
            enabled: true,
            filter: Filter::All.into(),
        },
        commits: Mutex::new(Vec::new()),
    };
    let config = WorkerConfig {
        max_commit_rows: 1000,
        prepared_bytes: 64 << 20,
        chain: Chain::new(1),
        batch_size: NonZeroU64::new(1).unwrap(),
        block_concurrency: NonZeroUsize::new(1).unwrap(),
        poll_interval: Duration::from_millis(100),
    };
    let cache = FakeCache::default();
    let storage_writes = Semaphore::new(1);
    let telemetry = NoopTelemetry;
    let cancel = CancellationToken::new();
    let cancel_after_poll = async {
        tokio::task::yield_now().await;
        cancel.cancel();
    };

    let (outcome, ()) = tokio::join!(
        run_once(
            &config,
            PollContext {
                status: None,
                storage: &storage,
                source: &PendingSource,
                cache: &cache,
                history_writes: None,
                storage_writes: &storage_writes,
                sink: &NoopSink,
                telemetry: &telemetry,
                cancel: &cancel,
            },
        ),
        cancel_after_poll,
    );

    assert_eq!(outcome.unwrap(), PollOutcome::Cancelled);
    assert!(storage.commits.lock().unwrap().is_empty());
}

#[tokio::test]
async fn commits_cursor_progress_when_block_has_no_matches() {
    let storage = FakeStorage {
        gate: None,
        monitor: Monitor {
            activation: crate::monitor::Activation::default(),
            delivery: crate::monitor::DeliveryRoute::Original,
            id: MonitorId::new(7).unwrap(),
            chain: Chain::new(1),
            target: Target::Call(CallTarget {
                address: Address::ZERO,
                selector: [1, 2, 3, 4].into(),
                inputs: Vec::new(),
            })
            .into(),
            start_block: 10,
            end_block: None,
            decode_policy: crate::monitor::DecodePolicy::Strict,
            generation: 0,
            cursor_hash: None,
            cursor: Cursor(None),
            completed: false,
            enabled: true,
            filter: Filter::All.into(),
        },
        commits: Mutex::new(Vec::new()),
    };
    let config = WorkerConfig {
        max_commit_rows: 1000,
        prepared_bytes: 64 << 20,
        chain: Chain::new(1),
        batch_size: NonZeroU64::new(1).unwrap(),
        block_concurrency: NonZeroUsize::new(1).unwrap(),
        poll_interval: Duration::from_millis(100),
    };
    let storage_writes = Semaphore::new(1);
    let telemetry = NoopTelemetry;
    let poll = completed(
        run_once(
            &config,
            PollContext {
                status: None,
                storage: &storage,
                source: &FakeSource,
                cache: &FakeCache::default(),
                history_writes: None,
                storage_writes: &storage_writes,
                sink: &NoopSink,
                telemetry: &telemetry,
                cancel: &CancellationToken::new(),
            },
        )
        .await
        .unwrap(),
    );

    assert_eq!(poll.finalized_head, 10);
    assert_eq!(poll.decoded, 0);
    let commits = storage.commits.lock().unwrap();
    assert_eq!(commits.len(), 1);
    assert_eq!(commits[0].boundary.number, 10);
    assert_eq!(commits[0].monitors[0].id.get(), 7);
}

#[tokio::test]
async fn fetches_execution_only_for_indexed_call_targets() {
    let storage = FakeStorage {
        gate: None,
        monitor: Monitor {
            activation: crate::monitor::Activation::default(),
            delivery: crate::monitor::DeliveryRoute::Original,
            id: MonitorId::new(7).unwrap(),
            chain: Chain::new(1),
            target: Target::Call(CallTarget {
                address: Address::ZERO,
                selector: [1, 2, 3, 4].into(),
                inputs: Vec::new(),
            })
            .into(),
            start_block: 10,
            end_block: None,
            decode_policy: crate::monitor::DecodePolicy::Strict,
            generation: 0,
            cursor_hash: None,
            cursor: Cursor(None),
            completed: false,
            enabled: true,
            filter: Filter::All.into(),
        },
        commits: Mutex::new(Vec::new()),
    };
    let source = CandidateSource::default();
    let config = WorkerConfig {
        max_commit_rows: 1000,
        prepared_bytes: 64 << 20,
        chain: Chain::new(1),
        batch_size: NonZeroU64::new(1).unwrap(),
        block_concurrency: NonZeroUsize::new(1).unwrap(),
        poll_interval: Duration::from_millis(100),
    };

    completed(
        run_once(
            &config,
            PollContext {
                status: None,
                storage: &storage,
                source: &source,
                cache: &FakeCache::default(),
                history_writes: None,
                storage_writes: &Semaphore::new(1),
                sink: &NoopSink,
                telemetry: &NoopTelemetry,
                cancel: &CancellationToken::new(),
            },
        )
        .await
        .unwrap(),
    );

    assert_eq!(*source.candidates.lock().unwrap(), [B256::repeat_byte(1)]);
}

fn call_monitor(id: u64) -> Monitor {
    let target = Target::Call(CallTarget {
        address: Address::ZERO,
        selector: [1, 2, 3, 4].into(),
        inputs: Vec::new(),
    });
    Monitor {
        activation: crate::monitor::Activation::default(),
        delivery: crate::monitor::DeliveryRoute::Original,
        id: MonitorId::new(id).unwrap(),
        chain: Chain::new(1),
        target: target.into(),
        start_block: 10,
        end_block: None,
        decode_policy: crate::monitor::DecodePolicy::Strict,
        generation: 0,
        cursor_hash: None,
        cursor: Cursor(None),
        completed: false,
        enabled: true,
        filter: Filter::All.into(),
    }
}

fn mixed_monitors() -> MultiMonitorStorage {
    let mut activity = call_monitor(7);
    activity.target = Target::AddressActivity(Address::ZERO).into();
    activity.end_block = Some(12);
    let mut event = call_monitor(8);
    event.target = Target::Event(EventTarget {
        address: Address::repeat_byte(1),
        topic0: B256::repeat_byte(2),
        params: Vec::new(),
    })
    .into();
    event.end_block = Some(12);
    MultiMonitorStorage {
        retained: None,
        monitors: vec![activity, event],
        commits: Mutex::default(),
    }
}

async fn run_mixed(
    source: &dyn BlockSource,
    storage: &MultiMonitorStorage,
) -> anyhow::Result<PollOutcome> {
    run_once(
        &WorkerConfig {
            chain: Chain::new(1),
            prepared_bytes: 64 << 20,
            max_commit_rows: 1000,
            batch_size: NonZeroU64::new(3).unwrap(),
            block_concurrency: NonZeroUsize::new(2).unwrap(),
            poll_interval: Duration::from_secs(30),
        },
        PollContext {
            status: None,
            storage,
            source,
            cache: &FakeCache::default(),
            history_writes: None,
            storage_writes: &Semaphore::new(1),
            sink: &NoopSink,
            telemetry: &NoopTelemetry,
            cancel: &CancellationToken::new(),
        },
    )
    .await
}

#[tokio::test]
async fn sparse_coverage_stops_before_failed_candidates_and_restarts_at_the_gap() {
    let storage = MultiMonitorStorage {
        retained: None,
        monitors: vec![call_monitor(7)],
        commits: Mutex::default(),
    };
    let mut source = ParallelSource { candidate: Some(13), ..ParallelSource::new(Some(12)) };
    assert!(run_mixed(&source, &storage).await.is_err());
    assert!(storage.commits.lock().unwrap().is_empty());
    source.candidate = Some(12);
    assert!(run_mixed(&source, &storage).await.is_err());
    assert_eq!(source.reads.load(Ordering::SeqCst), 1);
    assert_eq!(storage.load_monitors(Chain::new(1)).await.unwrap()[0].cursor, Cursor(Some(11)));
    source.fail_at = None;
    run_mixed(&source, &storage).await.unwrap();
    let commits = storage.commits.lock().unwrap();
    let intervals: Vec<_> = commits.iter().map(|c| (c.from_block, c.boundary.number)).collect();
    assert_eq!(intervals, [(10, 11), (12, 12)]);
    assert_eq!(source.reads.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn restores_receipt_dependent_progress_without_repeating_events() {
    let source = MixedReceiptSource { missing: AtomicBool::new(true), ..Default::default() };
    let storage = mixed_monitors();
    for _ in 0..2 {
        let error = run_mixed(&source, &storage).await.unwrap_err();
        assert!(error.to_string().contains("receipt missing at block 11"));
        let monitors = storage.load_monitors(Chain::new(1)).await.unwrap();
        assert_eq!(monitors[0].cursor, Cursor(Some(10)));
        assert_eq!(monitors[1].cursor, Cursor(Some(12)));
        assert_eq!(monitors[1].cursor_hash, Some(MixedReceiptSource::hash(12)));
    }

    source.missing.store(false, Ordering::Relaxed);
    assert_eq!(completed(run_mixed(&source, &storage).await.unwrap()).decoded, 2);
    let clean = mixed_monitors();
    assert_eq!(completed(run_mixed(&source, &clean).await.unwrap()).decoded, 6);
    let results = |storage: &MultiMonitorStorage| {
        let mut results: Vec<_> = storage
            .commits
            .lock()
            .unwrap()
            .iter()
            .flat_map(|commit| &commit.results)
            .map(|row| match row {
                crate::DecodedResult::AddressActivity(row) => {
                    (row.monitor_id.get(), row.block_number, row.transaction_hash)
                }
                crate::DecodedResult::Event(row) => {
                    (row.monitor_id.get(), row.block_number, row.transaction_hash)
                }
                crate::DecodedResult::Call(_) => unreachable!(),
            })
            .collect();
        results.sort_unstable();
        results
    };
    assert_eq!(results(&storage), results(&clean));
}

#[tokio::test]
async fn detects_a_conflicting_interior_log_hash_even_with_a_missing_receipt() {
    let source = MixedReceiptSource { missing: AtomicBool::new(true), conflicting_log: true };
    let storage = mixed_monitors();
    let error = run_mixed(&source, &storage).await.unwrap_err();
    let mismatch = error.downcast_ref::<crate::CheckpointMismatch>().unwrap();
    assert_eq!(mismatch.number, 11);
    assert_eq!(mismatch.expected, MixedReceiptSource::hash(11));
    assert_eq!(mismatch.observed, B256::ZERO);
    let monitors = storage.load_monitors(Chain::new(1)).await.unwrap();
    assert!(monitors.iter().all(|monitor| monitor.cursor == Cursor(Some(10))));
}

#[tokio::test]
async fn fetches_once_and_fans_out_overlapping_call_monitors() {
    let storage = MultiMonitorStorage {
        retained: None,
        monitors: vec![call_monitor(7), call_monitor(8)],
        commits: Mutex::new(Vec::new()),
    };
    let source = CandidateSource::default();
    let config = WorkerConfig {
        max_commit_rows: 1000,
        prepared_bytes: 64 << 20,
        chain: Chain::new(1),
        batch_size: NonZeroU64::new(1).unwrap(),
        block_concurrency: NonZeroUsize::new(1).unwrap(),
        poll_interval: Duration::from_millis(100),
    };

    let poll = completed(
        run_once(
            &config,
            PollContext {
                status: None,
                storage: &storage,
                source: &source,
                cache: &FakeCache::default(),
                history_writes: None,
                storage_writes: &Semaphore::new(1),
                sink: &NoopSink,
                telemetry: &NoopTelemetry,
                cancel: &CancellationToken::new(),
            },
        )
        .await
        .unwrap(),
    );

    assert_eq!(*source.candidates.lock().unwrap(), [B256::repeat_byte(1)]);
    assert_eq!(poll.decoded, 2);
    let commits = storage.commits.lock().unwrap();
    assert_eq!(commits.len(), 1);
    assert_eq!(
        commits[0].monitors.iter().map(|monitor| monitor.id.get()).collect::<Vec<_>>(),
        [7, 8]
    );
    assert_eq!(
        commits[0]
            .results
            .iter()
            .map(|result| match result {
                crate::DecodedResult::Call(call) => call.monitor_id.get(),
                _ => panic!("unexpected result kind"),
            })
            .collect::<Vec<_>>(),
        [7, 8]
    );
}

#[tokio::test]
async fn splits_overlapping_monitors_at_the_transaction_row_limit() {
    let storage = MultiMonitorStorage {
        retained: None,
        monitors: vec![call_monitor(7), call_monitor(8)],
        commits: Mutex::new(Vec::new()),
    };
    let config = WorkerConfig {
        chain: Chain::new(1),
        prepared_bytes: 64 << 20,
        max_commit_rows: 1,
        batch_size: NonZeroU64::MIN,
        block_concurrency: NonZeroUsize::MIN,
        poll_interval: Duration::from_secs(30),
    };
    let context = PollContext {
        storage: &storage,
        status: None,
        source: &CandidateSource::default(),
        cache: &FakeCache::default(),
        history_writes: None,
        storage_writes: &Semaphore::new(1),
        sink: &NoopSink,
        telemetry: &NoopTelemetry,
        cancel: &CancellationToken::new(),
    };
    assert_eq!(completed(run_once(&config, context).await.unwrap()).decoded, 2);
    let commits = storage.commits.lock().unwrap();
    assert_eq!(commits.len(), 2);
    assert!(commits.iter().all(|commit| commit.monitors.len() == 1 && commit.results.len() == 1));
    assert_ne!(commits[0].id(), commits[1].id());
}

#[tokio::test]
async fn singleton_hash_conflict_reports_the_fenced_epoch_before_publication() {
    let source = RecordingLogSource {
        hash_after_query: Some(B256::repeat_byte(2)),
        ..RecordingLogSource::default()
    };
    let mut monitor = call_monitor(7);
    monitor.target = Target::Event(EventTarget {
        address: Address::ZERO,
        topic0: B256::ZERO,
        params: Vec::new(),
    })
    .into();
    let storage = FakeStorage { gate: None, monitor, commits: Mutex::default() };
    let config = WorkerConfig {
        chain: Chain::new(1),
        prepared_bytes: 64 << 20,
        max_commit_rows: 10,
        batch_size: NonZeroU64::MIN,
        block_concurrency: NonZeroUsize::MIN,
        poll_interval: Duration::from_secs(30),
    };
    let context = PollContext {
        storage: &storage,
        status: None,
        source: &source,
        cache: &FakeCache::default(),
        history_writes: None,
        storage_writes: &Semaphore::new(1),
        sink: &NoopSink,
        telemetry: &NoopTelemetry,
        cancel: &CancellationToken::new(),
    };
    let error = run_once(&config, context).await.unwrap_err();
    let fenced = error.downcast_ref::<super::FencedConflict>().unwrap();
    assert_eq!(fenced.epoch, 1);
    assert_eq!(
        fenced.conflict,
        crate::CheckpointMismatch {
            chain: config.chain,
            number: 10,
            expected: B256::ZERO,
            observed: B256::repeat_byte(2)
        }
    );
    assert!(storage.commits.lock().unwrap().is_empty());
}

#[test]
fn rejects_a_result_from_a_conflicting_finalized_boundary() {
    let monitor = call_monitor(7);
    let boundary = crate::BlockRef {
        chain: monitor.chain,
        number: 10,
        hash: B256::ZERO,
        parent_hash: B256::ZERO,
    };
    let row = crate::DecodedCall {
        monitor_id: monitor.id,
        block_number: 10,
        block_hash: B256::repeat_byte(2),
        transaction_index: 0,
        transaction_hash: B256::ZERO,
        from: Address::ZERO,
        to: Address::ZERO,
        params: Vec::new(),
    };
    let commit = BlockCommit {
        chain: monitor.chain,
        writer_epoch: 1,
        from_block: 10,
        boundary,
        monitors: vec![Arc::new(monitor)],
        results: vec![crate::DecodedResult::Call(row)],
        rejections: Vec::new(),
        exceptions: Vec::new(),
    };
    assert_eq!(
        commit.validate().unwrap_err().downcast::<crate::CheckpointMismatch>().unwrap(),
        crate::CheckpointMismatch {
            chain: commit.chain,
            number: 10,
            expected: B256::ZERO,
            observed: B256::repeat_byte(2)
        }
    );
}

#[tokio::test]
async fn retention_holds_one_monitor_and_immediately_replans_its_healthy_neighbor() {
    let storage = MultiMonitorStorage {
        retained: Some((MonitorId::new(7).unwrap(), 0)),
        monitors: vec![call_monitor(7), call_monitor(8)],
        commits: Mutex::new(Vec::new()),
    };
    let config = WorkerConfig {
        chain: Chain::new(1),
        prepared_bytes: 64 << 20,
        max_commit_rows: 1000,
        batch_size: NonZeroU64::MIN,
        block_concurrency: NonZeroUsize::MIN,
        poll_interval: Duration::from_secs(30),
    };
    let context = PollContext {
        storage: &storage,
        status: None,
        source: &CandidateSource::default(),
        cache: &FakeCache::default(),
        history_writes: None,
        storage_writes: &Semaphore::new(1),
        sink: &NoopSink,
        telemetry: &NoopTelemetry,
        cancel: &CancellationToken::new(),
    };
    let mut state = super::LaneState::default();
    let first = completed(
        super::poll(&config, context, "primary", None, super::Lane::All, &mut state).await.unwrap(),
    );
    assert!(first.backlogged);
    assert!(storage.commits.lock().unwrap().is_empty());
    let last = super::poll(&config, context, "primary", None, super::Lane::All, &mut state)
        .await
        .unwrap_err();
    assert!(last.to_string().contains("retention"));
    let commits = storage.commits.lock().unwrap();
    assert_eq!(commits.len(), 1);
    assert_eq!(commits[0].monitors.len(), 1);
    assert_eq!(commits[0].monitors[0].id.get(), 8);
}

#[tokio::test]
async fn retention_replans_and_publishes_the_prefix_that_fits_without_backoff() {
    let source = RecordingLogSource::default();
    let mut monitor = call_monitor(7);
    monitor.target = Target::Event(EventTarget {
        address: Address::repeat_byte(1),
        topic0: B256::repeat_byte(2),
        params: Vec::new(),
    })
    .into();
    monitor.start_block = 10;
    monitor.end_block = Some(12);
    let storage = MultiMonitorStorage {
        retained: Some((monitor.id, 2)),
        monitors: vec![monitor],
        commits: Mutex::new(Vec::new()),
    };
    let config = WorkerConfig {
        chain: Chain::new(1),
        prepared_bytes: 64 << 20,
        max_commit_rows: 1000,
        batch_size: NonZeroU64::new(3).unwrap(),
        block_concurrency: NonZeroUsize::MIN,
        poll_interval: Duration::from_secs(30),
    };
    let context = PollContext {
        storage: &storage,
        status: None,
        source: &source,
        cache: &FakeCache::default(),
        history_writes: None,
        storage_writes: &Semaphore::new(1),
        sink: &NoopSink,
        telemetry: &NoopTelemetry,
        cancel: &CancellationToken::new(),
    };
    let mut state = super::LaneState::default();
    for _ in 0..2 {
        let result = completed(
            super::poll(&config, context, "primary", None, super::Lane::All, &mut state)
                .await
                .unwrap(),
        );
        assert!(result.backlogged);
        assert!(state.error.is_none());
    }
    let commits = storage.commits.lock().unwrap();
    assert_eq!(commits.len(), 1);
    assert_eq!((commits[0].from_block, commits[0].boundary.number), (10, 11));
    assert_eq!(
        *source.ranges.lock().unwrap(),
        [BlockRange::new(10, 12).unwrap(), BlockRange::new(10, 11).unwrap()]
    );
}

#[tokio::test]
async fn fetches_contiguous_event_blocks_with_one_ranged_log_query() {
    let address = Address::repeat_byte(1);
    let topic0 = B256::repeat_byte(2);
    let make_monitor = |id| Monitor {
        activation: crate::monitor::Activation::default(),
        delivery: crate::monitor::DeliveryRoute::Original,
        id: MonitorId::new(id).unwrap(),
        chain: Chain::new(1),
        target: Target::Event(EventTarget { address, topic0, params: Vec::new() }).into(),
        start_block: 10,
        end_block: Some(12),
        decode_policy: crate::monitor::DecodePolicy::Strict,
        generation: 0,
        cursor_hash: None,
        cursor: Cursor(None),
        completed: false,
        enabled: true,
        filter: Filter::All.into(),
    };
    let storage = MultiMonitorStorage {
        retained: None,
        monitors: vec![make_monitor(7), make_monitor(8)],
        commits: Mutex::new(Vec::new()),
    };
    let source = RecordingLogSource {
        logs: vec![crate::SourceLog { block_hash: B256::ZERO, ..MixedReceiptSource::log(11) }],
        ..Default::default()
    };
    let config = WorkerConfig {
        max_commit_rows: 1000,
        prepared_bytes: 64 << 20,
        chain: Chain::new(1),
        batch_size: NonZeroU64::new(3).unwrap(),
        block_concurrency: NonZeroUsize::new(3).unwrap(),
        poll_interval: Duration::from_millis(100),
    };

    let poll = completed(
        run_once(
            &config,
            PollContext {
                status: None,
                storage: &storage,
                source: &source,
                cache: &FakeCache::default(),
                history_writes: None,
                storage_writes: &Semaphore::new(1),
                sink: &NoopSink,
                telemetry: &NoopTelemetry,
                cancel: &CancellationToken::new(),
            },
        )
        .await
        .unwrap(),
    );

    assert_eq!(poll.decoded, 2);
    let commits = storage.commits.lock().unwrap();
    assert_eq!(commits.len(), 1);
    assert_eq!((commits[0].from_block, commits[0].boundary.number), (10, 12));
    assert_eq!(*source.ranges.lock().unwrap(), [BlockRange::new(10, 12).unwrap()]);
    assert_eq!(source.headers.load(Ordering::SeqCst), 1);
    assert_eq!(
        *source.targets.lock().unwrap(),
        [vec![crate::ports::LogTarget::new(address, topic0)]]
    );
}

#[tokio::test]
async fn holds_strict_cursor_and_publishes_quarantine_and_healthy_matches() {
    use crate::abi::AbiParam;
    use crate::monitor::DecodePolicy;
    let address = Address::repeat_byte(1);
    let topic0 = B256::repeat_byte(2);
    let make_monitor = |id, policy, indexed| Monitor {
        activation: crate::monitor::Activation::default(),
        delivery: crate::monitor::DeliveryRoute::Original,
        id: MonitorId::new(id).unwrap(),
        chain: Chain::new(1),
        target: Target::Event(EventTarget {
            address,
            topic0,
            params: vec![
                AbiParam::new("value", alloy::dyn_abi::DynSolType::Uint(256))
                    .unwrap()
                    .with_indexed(indexed),
            ],
        })
        .into(),
        start_block: 10,
        end_block: Some(12),
        decode_policy: policy,
        generation: 0,
        cursor_hash: None,
        cursor: Cursor(None),
        completed: false,
        enabled: true,
        filter: Filter::All.into(),
    };
    let storage = MultiMonitorStorage {
        retained: None,
        monitors: vec![
            make_monitor(1, DecodePolicy::Strict, true),
            make_monitor(2, DecodePolicy::Quarantine, true),
            make_monitor(3, DecodePolicy::Strict, false),
        ],
        commits: Mutex::default(),
    };
    let source = RecordingLogSource {
        logs: vec![crate::SourceLog {
            block_number: Some(11),
            block_hash: B256::ZERO,
            transaction_hash: Some(B256::repeat_byte(3)),
            transaction_index: 7,
            log_index: Some(9),
            address,
            topics: vec![topic0],
            data: vec![0; 32].into(),
            removed: false,
        }],
        ..Default::default()
    };
    let config = WorkerConfig {
        max_commit_rows: 1000,
        prepared_bytes: 64 << 20,
        chain: Chain::new(1),
        batch_size: NonZeroU64::new(3).unwrap(),
        block_concurrency: NonZeroUsize::new(1).unwrap(),
        poll_interval: Duration::from_secs(1),
    };
    let error = run_once(
        &config,
        PollContext {
            status: None,
            storage: &storage,
            source: &source,
            cache: &FakeCache::default(),
            history_writes: None,
            storage_writes: &Semaphore::new(1),
            sink: &NoopSink,
            telemetry: &NoopTelemetry,
            cancel: &CancellationToken::new(),
        },
    )
    .await
    .unwrap_err();
    assert!(error.to_string().contains("monitor 1 held before block 11"));
    let commits = storage.commits.lock().unwrap();
    assert_eq!(commits.len(), 3);
    assert_eq!(commits[0].boundary.number, 10);
    assert_eq!(commits[0].monitors.len(), 3);
    assert_eq!(commits[1].exceptions.len(), 1);
    let exception = &commits[1].exceptions[0];
    assert_eq!(
        (exception.monitor_id, exception.transaction_index, exception.block_number),
        (2, 7, 11)
    );
    assert_eq!(commits[1].results.len(), 1);
    assert_eq!(commits[2].monitors.iter().map(|m| m.id.get()).collect::<Vec<_>>(), [2, 3]);
    assert_eq!(commits[2].boundary.number, 12);
}

#[tokio::test]
async fn submits_non_empty_batches_only_after_successful_commit() {
    let monitor = Monitor {
        activation: crate::monitor::Activation::default(),
        delivery: crate::monitor::DeliveryRoute::Original,
        id: MonitorId::new(7).unwrap(),
        chain: Chain::new(1),
        target: Target::Call(CallTarget {
            address: Address::ZERO,
            selector: [1, 2, 3, 4].into(),
            inputs: Vec::new(),
        })
        .into(),
        start_block: 10,
        end_block: None,
        decode_policy: crate::monitor::DecodePolicy::Strict,
        generation: 0,
        cursor_hash: None,
        cursor: Cursor(None),
        completed: false,
        enabled: true,
        filter: Filter::All.into(),
    };
    let config = WorkerConfig {
        max_commit_rows: 1000,
        prepared_bytes: 64 << 20,
        chain: Chain::new(1),
        batch_size: NonZeroU64::new(1).unwrap(),
        block_concurrency: NonZeroUsize::new(1).unwrap(),
        poll_interval: Duration::from_millis(100),
    };
    let sink = RecordingSink::default();
    let storage =
        FakeStorage { gate: None, monitor: monitor.clone(), commits: Mutex::new(Vec::new()) };
    completed(
        run_once(
            &config,
            PollContext {
                status: None,
                storage: &storage,
                source: &CandidateSource::default(),
                cache: &FakeCache::default(),
                history_writes: None,
                storage_writes: &Semaphore::new(1),
                sink: &sink,
                telemetry: &NoopTelemetry,
                cancel: &CancellationToken::new(),
            },
        )
        .await
        .unwrap(),
    );
    assert_eq!(storage.commits.lock().unwrap().len(), 1);
    assert_eq!(sink.0.load(std::sync::atomic::Ordering::Relaxed), 1);

    let sink = RecordingSink::default();
    assert!(
        run_once(
            &config,
            PollContext {
                status: None,
                storage: &RejectingStorage(monitor),
                source: &CandidateSource::default(),
                cache: &FakeCache::default(),
                history_writes: None,
                storage_writes: &Semaphore::new(1),
                sink: &sink,
                telemetry: &NoopTelemetry,
                cancel: &CancellationToken::new(),
            },
        )
        .await
        .is_err()
    );
    assert_eq!(sink.0.load(std::sync::atomic::Ordering::Relaxed), 0);
}

#[tokio::test]
async fn ignores_monitors_owned_by_another_chain() {
    let storage = FakeStorage {
        gate: None,
        monitor: Monitor {
            activation: crate::monitor::Activation::default(),
            delivery: crate::monitor::DeliveryRoute::Original,
            id: MonitorId::new(7).unwrap(),
            chain: Chain::new(2),
            target: Target::Call(CallTarget {
                address: Address::ZERO,
                selector: [1, 2, 3, 4].into(),
                inputs: Vec::new(),
            })
            .into(),
            start_block: 10,
            end_block: None,
            decode_policy: crate::monitor::DecodePolicy::Strict,
            generation: 0,
            cursor_hash: None,
            cursor: Cursor(None),
            completed: false,
            enabled: true,
            filter: Filter::All.into(),
        },
        commits: Mutex::new(Vec::new()),
    };
    let config = WorkerConfig {
        max_commit_rows: 1000,
        prepared_bytes: 64 << 20,
        chain: Chain::new(1),
        batch_size: NonZeroU64::new(1).unwrap(),
        block_concurrency: NonZeroUsize::new(1).unwrap(),
        poll_interval: Duration::from_millis(100),
    };
    let storage_writes = Semaphore::new(1);
    let telemetry = NoopTelemetry;

    let poll = completed(
        run_once(
            &config,
            PollContext {
                status: None,
                storage: &storage,
                source: &FakeSource,
                cache: &FakeCache::default(),
                history_writes: None,
                storage_writes: &storage_writes,
                sink: &NoopSink,
                telemetry: &telemetry,
                cancel: &CancellationToken::new(),
            },
        )
        .await
        .unwrap(),
    );

    assert_eq!(poll.finalized_head, 10);
    assert!(storage.commits.lock().unwrap().is_empty());
}

#[tokio::test]
async fn status_keeps_last_head_and_degrades_after_rpc_failure() {
    let status = ChainStatus::running(1, 9);
    let storage = FakeStorage {
        gate: None,
        monitor: Monitor {
            activation: crate::monitor::Activation::default(),
            delivery: crate::monitor::DeliveryRoute::Original,
            id: MonitorId::new(7).unwrap(),
            chain: Chain::new(1),
            target: Target::Call(CallTarget {
                address: Address::ZERO,
                selector: [1, 2, 3, 4].into(),
                inputs: Vec::new(),
            })
            .into(),
            start_block: 11,
            end_block: None,
            decode_policy: crate::monitor::DecodePolicy::Strict,
            generation: 0,
            cursor_hash: None,
            cursor: Cursor(None),
            completed: false,
            enabled: true,
            filter: Filter::All.into(),
        },
        commits: Mutex::new(Vec::new()),
    };
    let config = WorkerConfig {
        max_commit_rows: 1000,
        prepared_bytes: 64 << 20,
        chain: Chain::new(1),
        batch_size: NonZeroU64::new(1).unwrap(),
        block_concurrency: NonZeroUsize::new(1).unwrap(),
        poll_interval: Duration::from_millis(100),
    };
    let storage_writes = Semaphore::new(1);
    let telemetry = NoopTelemetry;

    let poll = completed(
        run_once(
            &config,
            PollContext {
                status: None,
                storage: &storage,
                source: &FakeSource,
                cache: &FakeCache::default(),
                history_writes: None,
                storage_writes: &storage_writes,
                sink: &NoopSink,
                telemetry: &telemetry,
                cancel: &CancellationToken::new(),
            },
        )
        .await
        .unwrap(),
    );
    status.record_success(poll.finalized_head);

    let error = run_once(
        &config,
        PollContext {
            status: None,
            storage: &storage,
            source: &UnsupportedFinalizedSource,
            cache: &FakeCache::default(),
            history_writes: None,
            storage_writes: &storage_writes,
            sink: &NoopSink,
            telemetry: &telemetry,
            cancel: &CancellationToken::new(),
        },
    )
    .await
    .unwrap_err();
    status.record_error(&error);

    let snapshot = status.snapshot();
    assert_eq!(snapshot.finalized_head, Some(10));
    assert_eq!(snapshot.worker_state, crate::status::WorkerState::Degraded);
    assert!(snapshot.last_error.unwrap().contains("invalid argument"));
}

#[tokio::test]
async fn prepares_concurrently_but_commits_in_block_order() {
    let storage = FakeStorage {
        gate: Some(CommitGate { started: tokio::sync::Notify::new(), release: Semaphore::new(0) }),
        monitor: Monitor {
            activation: crate::monitor::Activation::default(),
            delivery: crate::monitor::DeliveryRoute::Original,
            id: MonitorId::new(7).unwrap(),
            chain: Chain::new(1),
            target: Target::Call(CallTarget {
                address: Address::ZERO,
                selector: [1, 2, 3, 4].into(),
                inputs: Vec::new(),
            })
            .into(),
            start_block: 10,
            end_block: Some(41),
            decode_policy: crate::monitor::DecodePolicy::Strict,
            generation: 0,
            cursor_hash: None,
            cursor: Cursor(None),
            completed: false,
            enabled: true,
            filter: Filter::All.into(),
        },
        commits: Mutex::new(Vec::new()),
    };
    let source = ParallelSource { head: 41, ..ParallelSource::new(None) };
    let config = WorkerConfig {
        max_commit_rows: 1000,
        prepared_bytes: 64 << 20,
        chain: Chain::new(1),
        batch_size: NonZeroU64::new(32).unwrap(),
        block_concurrency: NonZeroUsize::new(3).unwrap(),
        poll_interval: Duration::from_millis(100),
    };

    let storage_writes = Semaphore::new(2);
    let history_writes = Semaphore::new(1);
    let gate = storage.gate.as_ref().unwrap();
    let cache = FakeCache::default();
    let cancel = CancellationToken::new();
    let context = PollContext {
        status: None,
        storage: &storage,
        source: &source,
        cache: &cache,
        history_writes: Some(&history_writes),
        storage_writes: &storage_writes,
        sink: &NoopSink,
        telemetry: &NoopTelemetry,
        cancel: &cancel,
    };
    let (result, ()) = tokio::join!(run_once(&config, context), async {
        tokio::time::timeout(Duration::from_secs(2), gate.started.notified()).await.unwrap();
        tokio::time::sleep(Duration::from_millis(25)).await;
        assert_eq!(source.reads.load(Ordering::SeqCst), 3);
        assert!(history_writes.try_acquire().is_err());
        assert!(storage_writes.try_acquire().is_ok());
        gate.release.add_permits(1);
    });
    completed(result.unwrap());

    assert_eq!(source.maximum.load(Ordering::SeqCst), 3);
    let committed = storage
        .commits
        .lock()
        .unwrap()
        .iter()
        .map(|commit| commit.boundary.number)
        .collect::<Vec<_>>();
    assert_eq!(committed, (10..=41).collect::<Vec<_>>());
}

#[tokio::test]
async fn never_commits_past_a_failed_block() {
    let storage = FakeStorage {
        gate: None,
        monitor: Monitor {
            activation: crate::monitor::Activation::default(),
            delivery: crate::monitor::DeliveryRoute::Original,
            id: MonitorId::new(7).unwrap(),
            chain: Chain::new(1),
            target: Target::Call(CallTarget {
                address: Address::ZERO,
                selector: [1, 2, 3, 4].into(),
                inputs: Vec::new(),
            })
            .into(),
            start_block: 10,
            end_block: Some(12),
            decode_policy: crate::monitor::DecodePolicy::Strict,
            generation: 0,
            cursor_hash: None,
            cursor: Cursor(None),
            completed: false,
            enabled: true,
            filter: Filter::All.into(),
        },
        commits: Mutex::new(Vec::new()),
    };
    let source = ParallelSource::new(Some(11));
    let status = ChainStatus::starting(1, None);
    let config = WorkerConfig {
        max_commit_rows: 1000,
        prepared_bytes: 64 << 20,
        chain: Chain::new(1),
        batch_size: NonZeroU64::new(3).unwrap(),
        block_concurrency: NonZeroUsize::new(3).unwrap(),
        poll_interval: Duration::from_millis(100),
    };

    let error = run_once(
        &config,
        PollContext {
            status: Some(&status),
            storage: &storage,
            source: &source,
            cache: &FakeCache::default(),
            history_writes: None,
            storage_writes: &Semaphore::new(1),
            sink: &NoopSink,
            telemetry: &NoopTelemetry,
            cancel: &CancellationToken::new(),
        },
    )
    .await
    .unwrap_err();

    assert!(error.to_string().contains("block 11 failed"));
    let committed = storage
        .commits
        .lock()
        .unwrap()
        .iter()
        .map(|commit| commit.boundary.number)
        .collect::<Vec<_>>();
    assert_eq!(committed, [10]);
    let snapshot = status.snapshot();
    assert!(snapshot.last_successful_commit_at.is_some());
    assert_eq!(snapshot.lag_blocks, Some(2));
    assert_eq!(snapshot.blocked_ranges[0], crate::ports::BlockRange::new(11, 12));
}
